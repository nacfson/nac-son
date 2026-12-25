use std::collections::{BTreeMap, BTreeSet};

use gpui::{
    Context, EventEmitter, Font, FontWeight, InteractiveElement, IntoElement, ParentElement,
    Pixels, Render, Rgba, SharedString, StatefulInteractiveElement, Styled, Window, div, px,
};
use nacson_proto::{
    EnvironmentId, GlobalThreadRef, ProjectId, ShelfBucket, ThreadKindTag, ThreadSummary,
};

use crate::theme::{ACTIVE_ACCENT_BAR_PX, MIN_FONT_PX, OpenCodePlexTheme};

pub const SIDEBAR_WIDTH_PX: f32 = 280.0;
pub const OFFLINE_CACHE_BADGE: &str = "READ-ONLY CACHE";
pub const SIDEBAR_HEADER_FONT_PX: f32 = MIN_FONT_PX;
pub const SIDEBAR_BADGE_FONT_PX: f32 = MIN_FONT_PX;
pub const SIDEBAR_ROW_TITLE_FONT_PX: f32 = 13.0;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SidebarEvent {
    ThreadSelected(GlobalThreadRef),
    NewWorktreeRequested,
    HostFilterChanged(Option<EnvironmentId>),
    WorkingShelfToggled(bool),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SidebarState {
    pub host_filter: Option<EnvironmentId>,
    pub working_expanded: bool,
    pub selected: Option<GlobalThreadRef>,
}

impl SidebarState {
    pub fn set_host_filter(&mut self, filter: Option<EnvironmentId>) {
        self.host_filter = filter;
    }

    pub fn toggle_working_expanded(&mut self) {
        self.working_expanded = !self.working_expanded;
    }

    pub fn select_thread(&mut self, thread_ref: Option<GlobalThreadRef>) {
        self.selected = thread_ref;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SidebarSections {
    pub environments: Vec<EnvironmentId>,
    pub pinned: Vec<ThreadSummary>,
    pub needs_you: Vec<ThreadSummary>,
    pub needs_you_total: usize,
    pub working: Vec<ThreadSummary>,
    pub snoozed: Vec<ThreadSummary>,
    pub settled_by_project: BTreeMap<Option<ProjectId>, Vec<ThreadSummary>>,
}

impl SidebarSections {
    pub fn partition(summaries: &[ThreadSummary], filter: Option<&EnvironmentId>) -> Self {
        let local = EnvironmentId::local();
        let mut env_set = BTreeSet::new();
        let mut needs_you_total = 0;

        let mut pinned = Vec::new();
        let mut needs_you = Vec::new();
        let mut working = Vec::new();
        let mut snoozed = Vec::new();
        let mut settled_by_project: BTreeMap<Option<ProjectId>, Vec<ThreadSummary>> =
            BTreeMap::new();

        for summary in summaries {
            env_set.insert(summary.thread_ref.environment_id.clone());
            if summary.bucket == ShelfBucket::ActiveNeedsAttention {
                needs_you_total += 1;
            }
            if let Some(target_env) = filter
                && summary.thread_ref.environment_id != *target_env
            {
                continue;
            }
            match summary.bucket {
                ShelfBucket::Pinned => pinned.push(summary.clone()),
                ShelfBucket::ActiveNeedsAttention => needs_you.push(summary.clone()),
                ShelfBucket::Working => working.push(summary.clone()),
                ShelfBucket::Snoozed => snoozed.push(summary.clone()),
                ShelfBucket::Settled => settled_by_project
                    .entry(summary.project_id.clone())
                    .or_default()
                    .push(summary.clone()),
            }
        }

        let mut environments = Vec::with_capacity(env_set.len());
        if env_set.remove(&local) {
            environments.push(local);
        }
        environments.extend(env_set);

        needs_you.sort_by(|a, b| {
            b.needs_gate
                .cmp(&a.needs_gate)
                .then_with(|| b.last_seq.cmp(&a.last_seq))
                .then_with(|| a.thread_ref.cmp(&b.thread_ref))
        });
        sort_by_recent_seq(&mut pinned);
        sort_by_recent_seq(&mut working);
        sort_by_recent_seq(&mut snoozed);
        for rows in settled_by_project.values_mut() {
            sort_by_recent_seq(rows);
        }

        Self {
            environments,
            pinned,
            needs_you,
            needs_you_total,
            working,
            snoozed,
            settled_by_project,
        }
    }

    pub fn visible_working_rows(&self, state: &SidebarState) -> &[ThreadSummary] {
        if state.working_expanded {
            &self.working
        } else {
            &[]
        }
    }
}

fn sort_by_recent_seq(rows: &mut [ThreadSummary]) {
    rows.sort_by(|a, b| {
        b.last_seq
            .cmp(&a.last_seq)
            .then_with(|| a.thread_ref.cmp(&b.thread_ref))
    });
}

#[derive(Debug, Clone, PartialEq)]
pub struct SidebarChromeTokens {
    pub background: Rgba,
    pub card_background: Rgba,
    pub active_row_background: Rgba,
    pub canvas_ink: Rgba,
    pub ink: Rgba,
    pub muted_ink: Rgba,
    pub primary: Rgba,
    pub accent_bar: Rgba,
    pub hairline: Rgba,
    pub focus_border: Rgba,
    pub warning: Rgba,
    pub danger: Rgba,
    pub success: Rgba,
    pub info: Rgba,
    pub corner_radius: Pixels,
    pub hairline_width: Pixels,
    pub accent_bar_width: Pixels,
    pub header_font_px: Pixels,
    pub badge_font_px: Pixels,
    pub row_title_font_px: Pixels,
    pub chrome_font: Font,
    pub chrome_bold_font: Font,
    pub tabular_font: Font,
    pub tabular_bold_font: Font,
}

impl SidebarChromeTokens {
    pub fn from_theme(theme: OpenCodePlexTheme) -> Self {
        let chrome = theme.chrome_font();
        Self {
            background: theme.surface_1_color(),
            card_background: theme.surface_2_color(),
            active_row_background: theme.surface_3_color(),
            canvas_ink: theme.canvas_color(),
            ink: theme.ink_color(),
            muted_ink: theme.muted_ink_color(),
            primary: theme.primary_color(),
            accent_bar: theme.ink_color(),
            hairline: theme.hairline_color(),
            focus_border: theme.focus_border_color(),
            warning: theme.warning_color(),
            danger: theme.danger_color(),
            success: theme.success_color(),
            info: theme.info_color(),
            corner_radius: theme.corner_radius(),
            hairline_width: OpenCodePlexTheme::hairline_width(),
            accent_bar_width: OpenCodePlexTheme::active_accent_bar_width(),
            header_font_px: OpenCodePlexTheme::clamped_font_pixels(SIDEBAR_HEADER_FONT_PX),
            badge_font_px: OpenCodePlexTheme::clamped_font_pixels(SIDEBAR_BADGE_FONT_PX),
            row_title_font_px: OpenCodePlexTheme::clamped_font_pixels(SIDEBAR_ROW_TITLE_FONT_PX),
            chrome_font: chrome.to_gpui_font(FontWeight::NORMAL),
            chrome_bold_font: chrome.to_gpui_font(FontWeight::SEMIBOLD),
            tabular_font: chrome.to_gpui_tabular_font(FontWeight::NORMAL),
            tabular_bold_font: chrome.to_gpui_tabular_font(FontWeight::SEMIBOLD),
        }
    }
}

pub fn kind_badge(kind: ThreadKindTag) -> &'static str {
    match kind {
        ThreadKindTag::WorktreeAgent => "WT",
        ThreadKindTag::BotSession => "BOT",
        ThreadKindTag::BotGroupRoom => "ROOM",
    }
}

pub fn format_diff_stats(diff_stats: Option<(u32, u32)>) -> Option<String> {
    diff_stats.map(|(added, removed)| format!("+{added} -{removed}"))
}

pub fn row_status_indicator(summary: &ThreadSummary) -> Option<&'static str> {
    if summary.needs_gate {
        Some("GATE")
    } else if summary.unread {
        Some("UNREAD")
    } else {
        None
    }
}

pub fn working_toggle_label(count: usize, expanded: bool) -> String {
    let glyph = if expanded { '▾' } else { '▸' };
    format!("{glyph} WORKING ({count})")
}

pub fn project_group_label(project_id: Option<&ProjectId>) -> &str {
    project_id.map_or("UNGROUPED", ProjectId::as_str)
}

pub fn is_selected(state: &SidebarState, summary: &ThreadSummary) -> bool {
    state.selected.as_ref() == Some(&summary.thread_ref)
}

pub fn host_status_badge(
    env: &EnvironmentId,
    offline: &BTreeSet<EnvironmentId>,
) -> Option<&'static str> {
    offline.contains(env).then_some(OFFLINE_CACHE_BADGE)
}

pub fn active_row_accent_width_px(selected: bool) -> f32 {
    if selected { ACTIVE_ACCENT_BAR_PX } else { 0.0 }
}

pub struct SidebarView {
    theme: OpenCodePlexTheme,
    state: SidebarState,
    summaries: Vec<ThreadSummary>,
    offline_environments: BTreeSet<EnvironmentId>,
}

impl EventEmitter<SidebarEvent> for SidebarView {}

impl SidebarView {
    pub fn new(theme: OpenCodePlexTheme) -> Self {
        Self {
            theme,
            state: SidebarState::default(),
            summaries: Vec::new(),
            offline_environments: BTreeSet::new(),
        }
    }

    pub fn with_summaries(mut self, summaries: Vec<ThreadSummary>) -> Self {
        self.summaries = summaries;
        self
    }

    pub fn with_state(mut self, state: SidebarState) -> Self {
        self.state = state;
        self
    }

    pub fn with_offline_environments(mut self, offline: BTreeSet<EnvironmentId>) -> Self {
        self.offline_environments = offline;
        self
    }

    pub fn state(&self) -> &SidebarState {
        &self.state
    }

    pub fn state_mut(&mut self) -> &mut SidebarState {
        &mut self.state
    }

    pub fn theme(&self) -> OpenCodePlexTheme {
        self.theme
    }

    pub fn set_theme(&mut self, theme: OpenCodePlexTheme) {
        self.theme = theme;
    }

    pub fn summaries(&self) -> &[ThreadSummary] {
        &self.summaries
    }

    pub fn set_summaries(&mut self, summaries: Vec<ThreadSummary>) {
        self.summaries = summaries;
    }

    pub fn offline_environments(&self) -> &BTreeSet<EnvironmentId> {
        &self.offline_environments
    }

    pub fn set_offline_environments(&mut self, offline: BTreeSet<EnvironmentId>) {
        self.offline_environments = offline;
    }

    pub fn sections(&self) -> SidebarSections {
        SidebarSections::partition(&self.summaries, self.state.host_filter.as_ref())
    }

    pub fn chrome_tokens(&self) -> SidebarChromeTokens {
        SidebarChromeTokens::from_theme(self.theme)
    }

    pub fn select_thread(&mut self, thread_ref: Option<GlobalThreadRef>) {
        self.state.select_thread(thread_ref);
    }

    pub fn set_host_filter(&mut self, filter: Option<EnvironmentId>) {
        self.state.set_host_filter(filter);
    }

    pub fn toggle_working_expanded(&mut self) {
        self.state.toggle_working_expanded();
    }

    fn render_header(
        &self,
        tokens: &SidebarChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        div()
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .px(px(12.0))
            .py(px(10.0))
            .border_b(tokens.hairline_width)
            .border_color(tokens.hairline)
            .child(
                div()
                    .font(tokens.chrome_bold_font.clone())
                    .text_size(tokens.header_font_px)
                    .text_color(tokens.ink)
                    .child("NAC-SON"),
            )
            .child(
                div()
                    .id("sidebar-new-worktree")
                    .cursor_pointer()
                    .px(px(8.0))
                    .py(px(4.0))
                    .rounded(tokens.corner_radius)
                    .bg(tokens.primary)
                    .font(tokens.chrome_bold_font.clone())
                    .text_size(tokens.badge_font_px)
                    .text_color(tokens.canvas_ink)
                    .on_click(cx.listener(|_this, _event, _window, cx| {
                        cx.emit(SidebarEvent::NewWorktreeRequested);
                    }))
                    .child("+ New"),
            )
    }

    fn render_host_filters(
        &self,
        environments: &[EnvironmentId],
        tokens: &SidebarChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let mut container = div()
            .flex()
            .flex_col()
            .gap(px(6.0))
            .px(px(12.0))
            .py(px(8.0))
            .border_b(tokens.hairline_width)
            .border_color(tokens.hairline);

        let all_active = self.state.host_filter.is_none();
        let mut pill_row = div()
            .flex()
            .flex_row()
            .flex_wrap()
            .gap(px(4.0))
            .child(render_filter_pill(
                SharedString::from("sidebar-filter-all"),
                SharedString::from("ALL"),
                all_active,
                tokens,
                cx.listener(|this, _event, _window, cx| {
                    this.state.set_host_filter(None);
                    cx.emit(SidebarEvent::HostFilterChanged(None));
                    cx.notify();
                }),
            ));

        for env in environments {
            let active = self.state.host_filter.as_ref() == Some(env);
            let env_for_click = env.clone();
            let id = SharedString::from(format!("sidebar-filter-host-{env}"));
            let label = SharedString::from(env.as_str().to_owned());
            pill_row = pill_row.child(render_filter_pill(
                id,
                label,
                active,
                tokens,
                cx.listener(move |this, _event, _window, cx| {
                    let next = Some(env_for_click.clone());
                    this.state.set_host_filter(next.clone());
                    cx.emit(SidebarEvent::HostFilterChanged(next));
                    cx.notify();
                }),
            ));
        }
        container = container.child(pill_row);

        let offline_in_catalog: Vec<&EnvironmentId> = environments
            .iter()
            .filter(|env| host_status_badge(env, &self.offline_environments).is_some())
            .collect();
        if !offline_in_catalog.is_empty() {
            let mut badges = div().flex().flex_col().gap(px(4.0));
            for env in offline_in_catalog {
                badges = badges.child(
                    div()
                        .flex()
                        .flex_row()
                        .items_center()
                        .justify_between()
                        .px(px(6.0))
                        .py(px(3.0))
                        .rounded(tokens.corner_radius)
                        .bg(tokens.card_background)
                        .border_1()
                        .border_color(tokens.warning)
                        .font(tokens.chrome_font.clone())
                        .text_size(tokens.badge_font_px)
                        .child(
                            div()
                                .text_color(tokens.ink)
                                .truncate()
                                .child(env.as_str().to_owned()),
                        )
                        .child(
                            div()
                                .flex_shrink_0()
                                .text_color(tokens.warning)
                                .child(OFFLINE_CACHE_BADGE),
                        ),
                );
            }
            container = container.child(badges);
        }

        container
    }

    fn render_thread_row(
        &self,
        section_key: &str,
        summary: &ThreadSummary,
        tokens: &SidebarChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let selected = is_selected(&self.state, summary);
        let thread_ref = summary.thread_ref.clone();
        let row_id = SharedString::from(format!("sidebar-row-{section_key}-{thread_ref}"));
        let row_bg = if selected {
            tokens.active_row_background
        } else {
            tokens.background
        };
        let accent_color = if selected {
            tokens.accent_bar
        } else {
            gpui::rgba(0x0000_0000)
        };
        let badge = kind_badge(summary.kind);
        let status = row_status_indicator(summary);

        let mut meta_row = div()
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .gap(px(6.0))
            .font(tokens.tabular_font.clone())
            .text_size(tokens.badge_font_px);

        let mut left_meta = div().flex().flex_row().items_center().gap(px(6.0)).min_w_0();
        left_meta = left_meta.child(
            div()
                .flex_shrink_0()
                .px(px(4.0))
                .py(px(1.0))
                .rounded(tokens.corner_radius)
                .bg(tokens.card_background)
                .border_1()
                .border_color(tokens.hairline)
                .text_color(tokens.muted_ink)
                .child(badge),
        );
        left_meta = left_meta.child(
            div()
                .truncate()
                .text_color(tokens.muted_ink)
                .child(summary.thread_ref.environment_id.as_str().to_owned()),
        );
        if let Some(status_label) = status {
            let status_color = if summary.needs_gate {
                tokens.warning
            } else {
                tokens.info
            };
            left_meta = left_meta.child(
                div()
                    .flex_shrink_0()
                    .text_color(status_color)
                    .font(tokens.chrome_bold_font.clone())
                    .child(status_label),
            );
        }
        meta_row = meta_row.child(left_meta);

        if let Some((added, removed)) = summary.diff_stats {
            meta_row = meta_row.child(
                div()
                    .flex()
                    .flex_row()
                    .flex_shrink_0()
                    .gap(px(4.0))
                    .font(tokens.tabular_font.clone())
                    .text_size(tokens.badge_font_px)
                    .child(div().text_color(tokens.success).child(format!("+{added}")))
                    .child(div().text_color(tokens.danger).child(format!("-{removed}"))),
            );
        }

        div()
            .id(row_id)
            .cursor_pointer()
            .flex()
            .flex_col()
            .gap(px(4.0))
            .w_full()
            .pl(px(9.0))
            .pr(px(12.0))
            .py(px(8.0))
            .bg(row_bg)
            .border_l(tokens.accent_bar_width)
            .border_color(accent_color)
            .hover(|style| {
                if selected {
                    style
                } else {
                    style.bg(tokens.card_background)
                }
            })
            .on_click(cx.listener(move |this, _event, _window, cx| {
                this.state.select_thread(Some(thread_ref.clone()));
                cx.emit(SidebarEvent::ThreadSelected(thread_ref.clone()));
                cx.notify();
            }))
            .child(
                div()
                    .w_full()
                    .truncate()
                    .font(if selected {
                        tokens.chrome_bold_font.clone()
                    } else {
                        tokens.chrome_font.clone()
                    })
                    .text_size(tokens.row_title_font_px)
                    .text_color(tokens.ink)
                    .child(summary.title.clone()),
            )
            .child(meta_row)
    }

    fn render_section_header(
        &self,
        title: &str,
        count_label: String,
        sub_label: Option<String>,
        tokens: &SidebarChromeTokens,
        accent_count: Option<Rgba>,
    ) -> impl IntoElement {
        let mut right = div().flex().flex_row().items_center().gap(px(6.0));
        if let Some(sub) = sub_label {
            right = right.child(
                div()
                    .font(tokens.tabular_font.clone())
                    .text_size(tokens.badge_font_px)
                    .text_color(tokens.muted_ink)
                    .child(sub),
            );
        }
        let pill_border = accent_count.unwrap_or(tokens.hairline);
        let pill_text = accent_count.unwrap_or(tokens.muted_ink);
        right = right.child(
            div()
                .px(px(6.0))
                .py(px(1.0))
                .rounded(tokens.corner_radius)
                .bg(tokens.card_background)
                .border_1()
                .border_color(pill_border)
                .font(tokens.tabular_bold_font.clone())
                .text_size(tokens.badge_font_px)
                .text_color(pill_text)
                .child(count_label),
        );

        div()
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .px(px(12.0))
            .py(px(6.0))
            .font(tokens.chrome_bold_font.clone())
            .text_size(tokens.header_font_px)
            .text_color(tokens.muted_ink)
            .child(title.to_owned())
            .child(right)
    }
}

fn render_filter_pill(
    id: SharedString,
    label: SharedString,
    active: bool,
    tokens: &SidebarChromeTokens,
    on_click: impl Fn(&gpui::ClickEvent, &mut Window, &mut gpui::App) + 'static,
) -> impl IntoElement {
    let bg = if active {
        tokens.primary
    } else {
        tokens.card_background
    };
    let fg = if active {
        tokens.canvas_ink
    } else {
        tokens.muted_ink
    };
    let border = if active {
        tokens.primary
    } else {
        tokens.hairline
    };

    div()
        .id(id)
        .cursor_pointer()
        .px(px(7.0))
        .py(px(2.0))
        .rounded(tokens.corner_radius)
        .bg(bg)
        .border_1()
        .border_color(border)
        .font(tokens.chrome_font.clone())
        .text_size(tokens.badge_font_px)
        .text_color(fg)
        .on_click(on_click)
        .child(label)
}

impl Render for SidebarView {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let tokens = self.chrome_tokens();
        let sections = self.sections();

        let mut scroll_body = div()
            .id("sidebar-scroll-body")
            .flex()
            .flex_col()
            .flex_1()
            .min_h_0()
            .overflow_y_scroll();

        if !sections.pinned.is_empty() {
            let mut group = div()
                .flex()
                .flex_col()
                .border_b(tokens.hairline_width)
                .border_color(tokens.hairline)
                .child(self.render_section_header(
                    "PINNED",
                    sections.pinned.len().to_string(),
                    None,
                    &tokens,
                    None,
                ));
            for row in &sections.pinned {
                group = group.child(self.render_thread_row("pinned", row, &tokens, cx));
            }
            scroll_body = scroll_body.child(group);
        }

        let needs_other = sections
            .needs_you_total
            .saturating_sub(sections.needs_you.len());
        let needs_sub = (needs_other > 0).then(|| format!("+{needs_other} other"));
        let needs_accent = (sections.needs_you_total > 0).then_some(tokens.warning);
        let mut needs_group = div()
            .flex()
            .flex_col()
            .border_b(tokens.hairline_width)
            .border_color(tokens.hairline)
            .child(self.render_section_header(
                "NEEDS YOU",
                sections.needs_you_total.to_string(),
                needs_sub,
                &tokens,
                needs_accent,
            ));
        for row in &sections.needs_you {
            needs_group = needs_group.child(self.render_thread_row("needs", row, &tokens, cx));
        }
        scroll_body = scroll_body.child(needs_group);

        let working_label =
            working_toggle_label(sections.working.len(), self.state.working_expanded);
        let mut working_group = div()
            .flex()
            .flex_col()
            .border_b(tokens.hairline_width)
            .border_color(tokens.hairline)
            .child(
                div()
                    .id("sidebar-working-toggle")
                    .cursor_pointer()
                    .flex()
                    .flex_row()
                    .items_center()
                    .justify_between()
                    .px(px(12.0))
                    .py(px(6.0))
                    .hover(|style| style.bg(tokens.card_background))
                    .font(tokens.tabular_bold_font.clone())
                    .text_size(tokens.header_font_px)
                    .text_color(tokens.muted_ink)
                    .on_click(cx.listener(|this, _event, _window, cx| {
                        this.state.toggle_working_expanded();
                        cx.emit(SidebarEvent::WorkingShelfToggled(
                            this.state.working_expanded,
                        ));
                        cx.notify();
                    }))
                    .child(working_label),
            );
        for row in sections.visible_working_rows(&self.state) {
            working_group =
                working_group.child(self.render_thread_row("working", row, &tokens, cx));
        }
        scroll_body = scroll_body.child(working_group);

        if !sections.snoozed.is_empty() {
            let mut snoozed_group = div()
                .flex()
                .flex_col()
                .border_b(tokens.hairline_width)
                .border_color(tokens.hairline)
                .child(self.render_section_header(
                    "SNOOZED",
                    sections.snoozed.len().to_string(),
                    None,
                    &tokens,
                    None,
                ));
            for row in &sections.snoozed {
                snoozed_group =
                    snoozed_group.child(self.render_thread_row("snoozed", row, &tokens, cx));
            }
            scroll_body = scroll_body.child(snoozed_group);
        }

        if !sections.settled_by_project.is_empty() {
            let settled_count: usize = sections.settled_by_project.values().map(Vec::len).sum();
            let mut settled_group = div().flex().flex_col().child(self.render_section_header(
                "SETTLED",
                settled_count.to_string(),
                None,
                &tokens,
                None,
            ));
            for (project_id, rows) in &sections.settled_by_project {
                let label = project_group_label(project_id.as_ref());
                settled_group = settled_group.child(
                    div()
                        .flex()
                        .flex_row()
                        .items_center()
                        .justify_between()
                        .px(px(12.0))
                        .py(px(4.0))
                        .font(tokens.tabular_font.clone())
                        .text_size(tokens.badge_font_px)
                        .text_color(tokens.muted_ink)
                        .child(label.to_owned())
                        .child(rows.len().to_string()),
                );
                let section_key = match project_id {
                    Some(id) => format!("settled-some-{}", id.as_str()),
                    None => "settled-none".to_owned(),
                };
                for row in rows {
                    settled_group =
                        settled_group.child(self.render_thread_row(&section_key, row, &tokens, cx));
                }
            }
            scroll_body = scroll_body.child(settled_group);
        }

        div()
            .flex()
            .flex_col()
            .w(px(SIDEBAR_WIDTH_PX))
            .h_full()
            .flex_shrink_0()
            .bg(tokens.background)
            .border_r(tokens.hairline_width)
            .border_color(tokens.hairline)
            .font(tokens.chrome_font.clone())
            .text_color(tokens.ink)
            .child(self.render_header(&tokens, cx))
            .child(self.render_host_filters(&sections.environments, &tokens, cx))
            .child(scroll_body)
    }
}


#[cfg(test)]
mod tests;
