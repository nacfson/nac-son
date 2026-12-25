use std::collections::HashMap;

use gpui::{
    Context, EventEmitter, FocusHandle, Focusable, Font, FontWeight, InteractiveElement,
    IntoElement, ParentElement, Pixels, Render, Rgba, SharedString, StatefulInteractiveElement,
    Styled, Window, div, px,
};
use nacson_proto::{GlobalThreadRef, ThreadKind, ThreadSummary};

use crate::sidebar::kind_badge;
use crate::theme::{MIN_FONT_PX, OpenCodePlexTheme};

pub(super) use super::controller::UserThreadAction;
use super::controller::{DriverFamily, NoticeSeverity, TimelineController, UiNotice};
use super::cards::{render_action_button, render_badge, render_draft_field, render_jump_chip};
use super::mentions::{
    COMPOSER_SHORTCUT_HINT, MentionCandidate, apply_mention_selection, copy_thread_reference,
    extract_active_at_query, format_token_progress, resolve_at_query_with_prs,
};

pub const TIMELINE_HEADER_FONT_PX: f32 = 14.0;
pub const TIMELINE_BODY_FONT_PX: f32 = 14.0;
pub const TIMELINE_CALLOUT_FONT_PX: f32 = 14.0;
pub const TIMELINE_META_FONT_PX: f32 = MIN_FONT_PX;
pub const TIMELINE_BADGE_FONT_PX: f32 = MIN_FONT_PX;
const MAX_VISIBLE_MENTIONS: usize = 6;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ActiveInputField {
    #[default]
    Composer,
    CommitMessage,
    PrTitle,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TimelineChromeTokens {
    pub canvas: Rgba,
    pub surface_1: Rgba,
    pub surface_2: Rgba,
    pub surface_3: Rgba,
    pub ink: Rgba,
    pub muted_ink: Rgba,
    pub primary: Rgba,
    pub hairline: Rgba,
    pub focus_border: Rgba,
    pub info: Rgba,
    pub success: Rgba,
    pub warning: Rgba,
    pub danger: Rgba,
    pub corner_radius: Pixels,
    pub hairline_width: Pixels,
    pub header_font_px: Pixels,
    pub body_font_px: Pixels,
    pub callout_font_px: Pixels,
    pub meta_font_px: Pixels,
    pub badge_font_px: Pixels,
    pub chrome_font: Font,
    pub chrome_bold_font: Font,
    pub tabular_font: Font,
    pub tabular_bold_font: Font,
    pub prose_font: Font,
    pub callout_font: Font,
}

impl TimelineChromeTokens {
    pub fn from_theme(theme: OpenCodePlexTheme) -> Self {
        let chrome = theme.chrome_font();
        Self {
            canvas: theme.canvas_color(),
            surface_1: theme.surface_1_color(),
            surface_2: theme.surface_2_color(),
            surface_3: theme.surface_3_color(),
            ink: theme.ink_color(),
            muted_ink: theme.muted_ink_color(),
            primary: theme.primary_color(),
            hairline: theme.hairline_color(),
            focus_border: theme.focus_border_color(),
            info: theme.info_color(),
            success: theme.success_color(),
            warning: theme.warning_color(),
            danger: theme.danger_color(),
            corner_radius: theme.corner_radius(),
            hairline_width: OpenCodePlexTheme::hairline_width(),
            header_font_px: OpenCodePlexTheme::clamped_font_pixels(TIMELINE_HEADER_FONT_PX),
            body_font_px: OpenCodePlexTheme::clamped_font_pixels(TIMELINE_BODY_FONT_PX),
            callout_font_px: OpenCodePlexTheme::clamped_font_pixels(TIMELINE_CALLOUT_FONT_PX),
            meta_font_px: OpenCodePlexTheme::clamped_font_pixels(TIMELINE_META_FONT_PX),
            badge_font_px: OpenCodePlexTheme::clamped_font_pixels(TIMELINE_BADGE_FONT_PX),
            chrome_font: chrome.to_gpui_font(FontWeight::NORMAL),
            chrome_bold_font: chrome.to_gpui_font(FontWeight::SEMIBOLD),
            tabular_font: chrome.to_gpui_tabular_font(FontWeight::NORMAL),
            tabular_bold_font: chrome.to_gpui_tabular_font(FontWeight::SEMIBOLD),
            prose_font: theme.prose_font().to_gpui_font(FontWeight::NORMAL),
            callout_font: theme.callout_font().to_gpui_font(FontWeight::NORMAL),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimelineViewEvent {
    ActionRequested(UserThreadAction),
    JumpToThread(GlobalThreadRef),
    CopyReferenceRequested(String),
    MentionSelected(MentionCandidate),
    NoticeDismissed,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TimelineDraftState {
    pub active_input: ActiveInputField,
    pub composer_text: String,
    pub attached_mentions: Vec<MentionCandidate>,
    pub selected_mention_idx: usize,
    pub mention_popup_dismissed: bool,
    pub commit_draft: String,
    pub pr_title_draft: String,
}

pub struct TimelineView {
    theme: OpenCodePlexTheme,
    controller: TimelineController,
    catalog: Vec<ThreadSummary>,
    pr_urls: HashMap<GlobalThreadRef, String>,
    focus_handle: Option<FocusHandle>,
    active_input: ActiveInputField,
    composer_text: String,
    attached_mentions: Vec<MentionCandidate>,
    selected_mention_idx: usize,
    mention_popup_dismissed: bool,
    commit_draft: String,
    pr_title_draft: String,
}

impl EventEmitter<TimelineViewEvent> for TimelineView {}

impl Focusable for TimelineView {
    fn focus_handle(&self, cx: &gpui::App) -> FocusHandle {
        self.focus_handle
            .clone()
            .unwrap_or_else(|| cx.focus_handle())
    }
}

impl TimelineView {
    pub fn new(theme: OpenCodePlexTheme, controller: TimelineController) -> Self {
        Self {
            theme,
            controller,
            catalog: Vec::new(),
            pr_urls: HashMap::new(),
            focus_handle: None,
            active_input: ActiveInputField::Composer,
            composer_text: String::new(),
            attached_mentions: Vec::new(),
            selected_mention_idx: 0,
            mention_popup_dismissed: false,
            commit_draft: String::new(),
            pr_title_draft: String::new(),
        }
    }

    pub fn with_focus_handle(mut self, handle: FocusHandle) -> Self {
        self.focus_handle = Some(handle);
        self
    }

    pub fn with_catalog(mut self, catalog: Vec<ThreadSummary>) -> Self {
        self.catalog = catalog;
        self
    }

    pub fn with_pr_urls(mut self, pr_urls: HashMap<GlobalThreadRef, String>) -> Self {
        self.pr_urls = pr_urls;
        self
    }

    pub fn set_thread_pr_url(&mut self, thread_ref: GlobalThreadRef, pr_url: Option<String>) {
        match pr_url {
            Some(url) if !url.trim().is_empty() => {
                self.pr_urls.insert(thread_ref, url.trim().to_owned());
            }
            _ => {
                self.pr_urls.remove(&thread_ref);
            }
        }
    }

    pub fn theme(&self) -> OpenCodePlexTheme {
        self.theme
    }

    pub fn set_theme(&mut self, theme: OpenCodePlexTheme) {
        self.theme = theme;
    }

    pub fn controller(&self) -> &TimelineController {
        &self.controller
    }

    pub fn controller_mut(&mut self) -> &mut TimelineController {
        &mut self.controller
    }

    pub fn set_catalog(&mut self, catalog: Vec<ThreadSummary>) {
        self.catalog = catalog;
    }

    pub fn active_input(&self) -> ActiveInputField {
        self.active_input
    }

    pub fn set_active_input(&mut self, field: ActiveInputField) {
        self.active_input = field;
    }

    pub fn set_composer_text(&mut self, text: String) {
        self.composer_text = text;
        self.mention_popup_dismissed = false;
        self.selected_mention_idx = 0;
    }

    pub fn clear_composer_submission(&mut self) {
        self.composer_text.clear();
        self.attached_mentions.clear();
        self.selected_mention_idx = 0;
        self.mention_popup_dismissed = false;
    }

    pub fn composer_text(&self) -> &str {
        &self.composer_text
    }

    pub fn commit_draft(&self) -> &str {
        &self.commit_draft
    }

    pub fn set_commit_draft(&mut self, draft: String) {
        self.commit_draft = draft;
    }

    pub fn pr_title_draft(&self) -> &str {
        &self.pr_title_draft
    }

    pub fn set_pr_title_draft(&mut self, draft: String) {
        self.pr_title_draft = draft;
    }

    pub fn attach_mention(&mut self, candidate: MentionCandidate) {
        if !self
            .attached_mentions
            .iter()
            .any(|existing| existing.thread_ref == candidate.thread_ref)
        {
            self.attached_mentions.push(candidate);
        }
    }

    pub fn attached_mentions(&self) -> &[MentionCandidate] {
        &self.attached_mentions
    }

    pub fn take_draft_state(&mut self) -> TimelineDraftState {
        TimelineDraftState {
            active_input: std::mem::take(&mut self.active_input),
            composer_text: std::mem::take(&mut self.composer_text),
            attached_mentions: std::mem::take(&mut self.attached_mentions),
            selected_mention_idx: std::mem::take(&mut self.selected_mention_idx),
            mention_popup_dismissed: std::mem::take(&mut self.mention_popup_dismissed),
            commit_draft: std::mem::take(&mut self.commit_draft),
            pr_title_draft: std::mem::take(&mut self.pr_title_draft),
        }
    }

    pub fn restore_draft_state(&mut self, draft: TimelineDraftState) {
        self.active_input = draft.active_input;
        self.composer_text = draft.composer_text;
        self.attached_mentions = draft.attached_mentions;
        self.selected_mention_idx = draft.selected_mention_idx;
        self.mention_popup_dismissed = draft.mention_popup_dismissed;
        self.commit_draft = draft.commit_draft;
        self.pr_title_draft = draft.pr_title_draft;
    }

    pub fn clear_draft_state(&mut self) {
        self.restore_draft_state(TimelineDraftState::default());
    }

    pub fn selected_mention_idx(&self) -> usize {
        self.selected_mention_idx
    }

    pub fn shows_driver_picker(&self) -> bool {
        !matches!(
            self.controller.thread_kind(),
            Some(ThreadKind::BotGroupRoom { .. })
        )
    }

    pub fn chrome_tokens(&self) -> TimelineChromeTokens {
        TimelineChromeTokens::from_theme(self.theme)
    }

    fn effective_pr_urls(&self) -> HashMap<GlobalThreadRef, String> {
        let mut urls = self.pr_urls.clone();
        if let Some(active_pr) = self.controller.active_pr_url() {
            urls.entry(self.controller.thread_ref().clone())
                .or_insert_with(|| active_pr.to_owned());
        }
        urls
    }

    pub fn visible_mention_candidates(&self) -> Vec<MentionCandidate> {
        if self.active_input != ActiveInputField::Composer || self.mention_popup_dismissed {
            return Vec::new();
        }
        let Some(query) = extract_active_at_query(&self.composer_text) else {
            return Vec::new();
        };
        let pr_urls = self.effective_pr_urls();
        resolve_at_query_with_prs(query, &self.catalog, &pr_urls)
            .into_iter()
            .take(MAX_VISIBLE_MENTIONS)
            .collect()
    }

    pub fn accept_mention(&mut self, candidate: MentionCandidate) -> TimelineViewEvent {
        self.composer_text = apply_mention_selection(&self.composer_text, &candidate.handle);
        self.attach_mention(candidate.clone());
        self.selected_mention_idx = 0;
        self.mention_popup_dismissed = false;
        TimelineViewEvent::MentionSelected(candidate)
    }

    pub fn handle_key_input(
        &mut self,
        key: &str,
        key_char: Option<&str>,
    ) -> Option<TimelineViewEvent> {
        let candidates = self.visible_mention_candidates();
        match key {
            "up" if !candidates.is_empty() => {
                let len = candidates.len();
                let current = self.selected_mention_idx.min(len - 1);
                self.selected_mention_idx = if current == 0 { len - 1 } else { current - 1 };
                None
            }
            "down" if !candidates.is_empty() => {
                let len = candidates.len();
                let current = self.selected_mention_idx.min(len - 1);
                self.selected_mention_idx = (current + 1) % len;
                None
            }
            "tab" if !candidates.is_empty() => {
                let idx = self.selected_mention_idx.min(candidates.len() - 1);
                Some(self.accept_mention(candidates[idx].clone()))
            }
            "enter" if !candidates.is_empty() => {
                let idx = self.selected_mention_idx.min(candidates.len() - 1);
                Some(self.accept_mention(candidates[idx].clone()))
            }
            "enter" => match self.active_input {
                ActiveInputField::Composer => Some(TimelineViewEvent::ActionRequested(
                    UserThreadAction::SendPrompt {
                        text: self.composer_text.clone(),
                        mentions: self.attached_mentions.clone(),
                    },
                )),
                ActiveInputField::CommitMessage => Some(TimelineViewEvent::ActionRequested(
                    UserThreadAction::Commit {
                        message: self.commit_draft.trim().to_owned(),
                    },
                )),
                ActiveInputField::PrTitle => Some(TimelineViewEvent::ActionRequested(
                    UserThreadAction::OpenPr {
                        title: self.pr_title_draft.trim().to_owned(),
                    },
                )),
            },
            "escape" => {
                if !candidates.is_empty() {
                    self.mention_popup_dismissed = true;
                } else {
                    self.active_input = ActiveInputField::Composer;
                }
                None
            }
            "backspace" => {
                self.active_buffer_mut().pop();
                if self.active_input == ActiveInputField::Composer {
                    self.mention_popup_dismissed = false;
                    self.selected_mention_idx = 0;
                }
                None
            }
            _ => {
                let ch = key_char.filter(|s| !s.is_empty())?;
                if ch.chars().any(char::is_control) {
                    return None;
                }
                self.active_buffer_mut().push_str(ch);
                if self.active_input == ActiveInputField::Composer {
                    self.mention_popup_dismissed = false;
                    self.selected_mention_idx = 0;
                }
                None
            }
        }
    }

    fn active_buffer_mut(&mut self) -> &mut String {
        match self.active_input {
            ActiveInputField::Composer => &mut self.composer_text,
            ActiveInputField::CommitMessage => &mut self.commit_draft,
            ActiveInputField::PrTitle => &mut self.pr_title_draft,
        }
    }

    fn handle_key_down(
        &mut self,
        event: &gpui::KeyDownEvent,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let mods = &event.keystroke.modifiers;
        let printable = if mods.control || mods.platform || mods.alt {
            None
        } else {
            event.keystroke.key_char.as_deref()
        };
        if let Some(emitted) = self.handle_key_input(&event.keystroke.key, printable) {
            cx.emit(emitted);
        }
        cx.notify();
    }

    fn focus_field(
        &mut self,
        field: ActiveInputField,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.active_input = field;
        let focus = self
            .focus_handle
            .get_or_insert_with(|| cx.focus_handle())
            .clone();
        window.focus(&focus, cx);
        cx.notify();
    }

    fn render_header(
        &self,
        tokens: &TimelineChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let env_label = self.controller.thread_ref().environment_id.as_str().to_owned();
        let copy_value = copy_thread_reference(&self.controller.self_mention_candidate());

        let mut title_cluster = div()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(8.0))
            .min_w_0()
            .child(
                div()
                    .truncate()
                    .font(tokens.chrome_bold_font.clone())
                    .text_size(tokens.header_font_px)
                    .text_color(tokens.ink)
                    .child(self.controller.title().to_owned()),
            )
            .child(render_badge(env_label, tokens.muted_ink, tokens));

        if let Some(kind) = self.controller.thread_kind() {
            title_cluster = title_cluster.child(self.render_kind_chip(kind, tokens));
        }

        if let Some(prov) = self.controller.provenance() {
            let parent = prov.parent_thread.clone();
            title_cluster = title_cluster.child(render_jump_chip(
                SharedString::from("timeline-provenance-parent"),
                SharedString::from(format!("← {parent}")),
                tokens,
                cx.listener(move |_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::JumpToThread(parent.clone()));
                }),
            ));
        }

        let top_row = div()
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .gap(px(8.0))
            .child(title_cluster)
            .child(render_action_button(
                SharedString::from("timeline-copy-ref"),
                SharedString::from("Copy Ref"),
                false,
                tokens,
                cx.listener(move |_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::CopyReferenceRequested(
                        copy_value.clone(),
                    ));
                }),
            ));

        let mut controls_row = div()
            .flex()
            .flex_row()
            .flex_wrap()
            .items_center()
            .justify_between()
            .gap(px(8.0));

        if self.shows_driver_picker() {
            let current_family = DriverFamily::of(self.controller.current_driver());
            let mut driver_pills = div().flex().flex_row().items_center().gap(px(4.0));
            for family in DriverFamily::ALL {
                let driver = self.controller.driver_for_family(family);
                let active = family == current_family;
                let label = family.label();
                driver_pills = driver_pills.child(render_action_button(
                    SharedString::from(format!("timeline-driver-{label}")),
                    SharedString::from(label),
                    active,
                    tokens,
                    cx.listener(move |_this, _event, _window, cx| {
                        cx.emit(TimelineViewEvent::ActionRequested(
                            UserThreadAction::SwitchDriver(driver.clone()),
                        ));
                    }),
                ));
            }
            controls_row = controls_row.child(driver_pills);
        }

        let pinned = self.controller.is_pinned();
        let snoozed = self.controller.is_snoozed();
        let commit_msg = self.commit_draft.trim().to_owned();
        let pr_title = self.pr_title_draft.trim().to_owned();

        let mut action_bar = div()
            .flex()
            .flex_row()
            .flex_wrap()
            .items_center()
            .gap(px(4.0));

        if self.controller.active_run().is_some() {
            action_bar = action_bar.child(render_action_button(
                SharedString::from("timeline-stop-btn"),
                SharedString::from("Stop"),
                false,
                tokens,
                cx.listener(|_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::ActionRequested(
                        UserThreadAction::StopRun,
                    ));
                }),
            ));
        }

        action_bar = action_bar
            .child(render_action_button(
                SharedString::from("timeline-pin-btn"),
                SharedString::from(if pinned { "Unpin" } else { "Pin" }),
                pinned,
                tokens,
                cx.listener(move |_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::ActionRequested(
                        UserThreadAction::SetPinned(!pinned),
                    ));
                }),
            ))
            .child(render_action_button(
                SharedString::from("timeline-snooze-btn"),
                SharedString::from(if snoozed { "Unsnooze" } else { "Snooze" }),
                snoozed,
                tokens,
                cx.listener(move |_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::ActionRequested(
                        UserThreadAction::SetSnoozed(!snoozed),
                    ));
                }),
            ))
            .child(render_action_button(
                SharedString::from("timeline-settle-btn"),
                SharedString::from("Settle"),
                self.controller.is_settled(),
                tokens,
                cx.listener(|_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::ActionRequested(UserThreadAction::Settle));
                }),
            ));

        let vcs_row = div()
            .flex()
            .flex_row()
            .flex_wrap()
            .items_center()
            .gap(px(6.0))
            .child(render_draft_field(
                SharedString::from("timeline-commit-input"),
                &self.commit_draft,
                "Commit message...",
                self.active_input == ActiveInputField::CommitMessage,
                tokens,
                cx.listener(|this, _event, window, cx| {
                    this.focus_field(ActiveInputField::CommitMessage, window, cx);
                }),
            ))
            .child(render_action_button(
                SharedString::from("timeline-vcs-commit"),
                SharedString::from("Commit"),
                false,
                tokens,
                cx.listener(move |_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::ActionRequested(
                        UserThreadAction::Commit {
                            message: commit_msg.clone(),
                        },
                    ));
                }),
            ))
            .child(render_action_button(
                SharedString::from("timeline-vcs-push"),
                SharedString::from("Push"),
                false,
                tokens,
                cx.listener(|_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::ActionRequested(UserThreadAction::Push));
                }),
            ))
            .child(render_draft_field(
                SharedString::from("timeline-pr-title-input"),
                &self.pr_title_draft,
                "PR title...",
                self.active_input == ActiveInputField::PrTitle,
                tokens,
                cx.listener(|this, _event, window, cx| {
                    this.focus_field(ActiveInputField::PrTitle, window, cx);
                }),
            ))
            .child(render_action_button(
                SharedString::from("timeline-vcs-pr"),
                SharedString::from("Open PR"),
                false,
                tokens,
                cx.listener(move |_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::ActionRequested(
                        UserThreadAction::OpenPr {
                            title: pr_title.clone(),
                        },
                    ));
                }),
            ));

        controls_row = controls_row.child(action_bar);

        div()
            .flex()
            .flex_col()
            .gap(px(8.0))
            .px(px(14.0))
            .py(px(10.0))
            .bg(tokens.surface_1)
            .border_b(tokens.hairline_width)
            .border_color(tokens.hairline)
            .child(top_row)
            .child(controls_row)
            .child(vcs_row)
    }

    pub(super) fn render_kind_chip(&self, kind: &ThreadKind, tokens: &TimelineChromeTokens) -> impl IntoElement {
        let mut row = div()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(6.0))
            .child(render_badge(
                kind_badge(kind.tag()).to_owned(),
                tokens.ink,
                tokens,
            ));

        match kind {
            ThreadKind::WorktreeAgent {
                branch,
                worktree_path,
                ..
            } => {
                row = row.child(
                    div()
                        .font(tokens.chrome_font.clone())
                        .text_size(tokens.meta_font_px)
                        .text_color(tokens.muted_ink)
                        .child(format!("{branch} · {}", worktree_path.display())),
                );
            }
            ThreadKind::BotSession {
                profile,
                tokens_used,
                handoff_at_tokens,
                ..
            } => {
                let effective_used = self
                    .controller
                    .token_progress()
                    .map_or(*tokens_used, |(used, _)| used);
                row = row
                    .child(
                        div()
                            .font(tokens.chrome_font.clone())
                            .text_size(tokens.meta_font_px)
                            .text_color(tokens.muted_ink)
                            .child(profile.clone()),
                    )
                    .child(
                        div()
                            .font(tokens.tabular_font.clone())
                            .text_size(tokens.meta_font_px)
                            .text_color(tokens.info)
                            .child(format_token_progress(effective_used, *handoff_at_tokens)),
                    );
            }
            ThreadKind::BotGroupRoom {
                participants,
                lead_bot,
                ..
            } => {
                row = row.child(
                    div()
                        .font(tokens.chrome_font.clone())
                        .text_size(tokens.meta_font_px)
                        .text_color(tokens.muted_ink)
                        .child(format!("lead @{lead_bot} · {}", participants.join(", "))),
                );
            }
        }
        row
    }

    fn render_notice_strip(
        &self,
        notice: &UiNotice,
        tokens: &TimelineChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let accent = match notice.severity {
            NoticeSeverity::Error => tokens.danger,
            NoticeSeverity::Warning => tokens.warning,
            NoticeSeverity::Info => tokens.info,
        };
        div()
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .gap(px(8.0))
            .px(px(14.0))
            .py(px(8.0))
            .bg(tokens.surface_2)
            .border_b(tokens.hairline_width)
            .border_color(accent)
            .child(
                div()
                    .font(tokens.chrome_bold_font.clone())
                    .text_size(tokens.meta_font_px)
                    .text_color(accent)
                    .child(notice.message.clone()),
            )
            .child(render_action_button(
                SharedString::from("timeline-notice-dismiss"),
                SharedString::from("Dismiss"),
                false,
                tokens,
                cx.listener(|this, _event, _window, cx| {
                    this.controller.clear_notice();
                    cx.emit(TimelineViewEvent::NoticeDismissed);
                    cx.notify();
                }),
            ))
    }

    fn render_composer(
        &self,
        tokens: &TimelineChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let mut footer = div()
            .flex()
            .flex_col()
            .gap(px(6.0))
            .px(px(14.0))
            .py(px(10.0))
            .bg(tokens.surface_1)
            .border_t(tokens.hairline_width)
            .border_color(tokens.hairline);

        let candidates = self.visible_mention_candidates();
        if !candidates.is_empty() {
            let selected = self.selected_mention_idx.min(candidates.len() - 1);
            let mut popup = div()
                .flex()
                .flex_row()
                .flex_wrap()
                .gap(px(4.0))
                .p(px(6.0))
                .rounded(tokens.corner_radius)
                .bg(tokens.surface_2)
                .border_1()
                .border_color(tokens.focus_border);
            for (idx, candidate) in candidates.into_iter().enumerate() {
                let id = SharedString::from(format!("timeline-mention-{}", candidate.thread_ref));
                let label = if candidate.active_pr_url.is_some() {
                    format!(
                        "{} ({}) PR",
                        candidate.handle, candidate.thread_ref.environment_id
                    )
                } else {
                    format!(
                        "{} ({})",
                        candidate.handle, candidate.thread_ref.environment_id
                    )
                };
                let picked = candidate.clone();
                popup = popup.child(render_action_button(
                    id,
                    SharedString::from(label),
                    idx == selected,
                    tokens,
                    cx.listener(move |this, _event, _window, cx| {
                        let emitted = this.accept_mention(picked.clone());
                        cx.emit(emitted);
                        cx.notify();
                    }),
                ));
            }
            footer = footer.child(popup);
        }

        if !self.attached_mentions.is_empty() {
            let mut chip_row = div().flex().flex_row().flex_wrap().gap(px(4.0));
            for chip in &self.attached_mentions {
                let label = match (chip.diff_stats, chip.active_pr_url.as_deref()) {
                    (Some((add, rem)), Some(_)) => format!(
                        "{} · {} (+{add} -{rem}) PR",
                        chip.handle, chip.thread_ref.environment_id
                    ),
                    (Some((add, rem)), None) => format!(
                        "{} · {} (+{add} -{rem})",
                        chip.handle, chip.thread_ref.environment_id
                    ),
                    (None, Some(_)) => {
                        format!("{} · {} PR", chip.handle, chip.thread_ref.environment_id)
                    }
                    (None, None) => {
                        format!("{} · {}", chip.handle, chip.thread_ref.environment_id)
                    }
                };
                chip_row = chip_row.child(render_badge(label, tokens.info, tokens));
            }
            footer = footer.child(chip_row);
        }

        let prompt_text = self.composer_text.clone();
        let prompt_mentions = self.attached_mentions.clone();
        let composer_focused = self.active_input == ActiveInputField::Composer;
        let input_bar = div()
            .id("timeline-composer-input")
            .cursor_text()
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .gap(px(8.0))
            .px(px(10.0))
            .py(px(8.0))
            .rounded(tokens.corner_radius)
            .bg(tokens.canvas)
            .border_1()
            .border_color(if composer_focused {
                tokens.focus_border
            } else {
                tokens.hairline
            })
            .on_click(cx.listener(|this, _event, window, cx| {
                this.focus_field(ActiveInputField::Composer, window, cx);
            }))
            .child(
                div()
                    .truncate()
                    .font(tokens.chrome_font.clone())
                    .text_size(tokens.body_font_px)
                    .text_color(if self.composer_text.is_empty() {
                        tokens.muted_ink
                    } else {
                        tokens.ink
                    })
                    .child(if self.composer_text.is_empty() {
                        "Type prompt, @thread/@bot, or /approve /deny /stop /status".to_owned()
                    } else {
                        self.composer_text.clone()
                    }),
            )
            .child(render_action_button(
                SharedString::from("timeline-composer-send"),
                SharedString::from("Send"),
                true,
                tokens,
                cx.listener(move |_this, _event, _window, cx| {
                    cx.emit(TimelineViewEvent::ActionRequested(
                        UserThreadAction::SendPrompt {
                            text: prompt_text.clone(),
                            mentions: prompt_mentions.clone(),
                        },
                    ));
                }),
            ));

        footer.child(input_bar).child(
            div()
                .font(tokens.chrome_font.clone())
                .text_size(tokens.badge_font_px)
                .text_color(tokens.muted_ink)
                .child(COMPOSER_SHORTCUT_HINT),
        )
    }
}

impl Render for TimelineView {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let focus = self
            .focus_handle
            .get_or_insert_with(|| cx.focus_handle())
            .clone();
        let tokens = self.chrome_tokens();
        let mut root = div()
            .id("timeline-root")
            .track_focus(&focus)
            .on_key_down(cx.listener(Self::handle_key_down))
            .flex()
            .flex_col()
            .flex_1()
            .min_w_0()
            .h_full()
            .bg(tokens.canvas)
            .text_color(tokens.ink)
            .child(self.render_header(&tokens, cx));

        if let Some(notice) = self.controller.active_notice() {
            root = root.child(self.render_notice_strip(notice, &tokens, cx));
        }

        let mut scroll_body = div()
            .id("timeline-scroll-body")
            .flex()
            .flex_col()
            .flex_1()
            .min_h_0()
            .overflow_y_scroll()
            .gap(px(8.0))
            .p(px(14.0));

        for event in self.controller.events() {
            scroll_body = scroll_body.child(self.render_event_card(event, &tokens, cx));
        }

        root.child(scroll_body)
            .child(self.render_composer(&tokens, cx))
    }
}

