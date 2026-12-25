use std::collections::HashMap;

use gpui::{
    Context, EventEmitter, Font, FontWeight, InteractiveElement, IntoElement, ParentElement,
    Pixels, Render, Rgba, SharedString, StatefulInteractiveElement, Styled, Window, div, px,
};
use nacson_proto::{EnvironmentId, PTY_RING_BUFFER_BYTES};

use crate::sidebar::OFFLINE_CACHE_BADGE;
use crate::theme::{ACTIVE_ACCENT_BAR_PX, MIN_FONT_PX, OpenCodePlexTheme};
use crate::timeline::NoticeSeverity;

use super::diff::{
    DiffFileViewState, DiffLayoutMode, InspectorController, InspectorNotice, format_byte_size,
};
use super::pty::TerminalGridAdapter;
use super::rows::{
    render_badge, render_diff_row, render_file_row, render_pill_button, render_status_row,
};

pub const INSPECTOR_HEADER_FONT_PX: f32 = MIN_FONT_PX;
pub const INSPECTOR_BODY_FONT_PX: f32 = MIN_FONT_PX;
pub const INSPECTOR_BADGE_FONT_PX: f32 = MIN_FONT_PX;
pub const INSPECTOR_CODE_FONT_PX: f32 = MIN_FONT_PX;
pub const INSPECTOR_FILE_LIST_WIDTH_PX: f32 = 220.0;
pub const MAX_RENDERED_DIFF_ROWS_STEP: usize = 1_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum InspectorTab {
    #[default]
    Diffs,
    Pty,
    Hermes,
}

impl InspectorTab {
    pub const ALL: [Self; 3] = [Self::Diffs, Self::Pty, Self::Hermes];

    pub const fn label(self) -> &'static str {
        match self {
            Self::Diffs => "Diffs",
            Self::Pty => "PTY",
            Self::Hermes => "Hermes",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HermesStatus {
    pub environment_id: EnvironmentId,
    pub online: bool,
    pub host_rendezvous_locked: bool,
    pub gateway_socket: String,
    pub coordinator_profile: String,
}

impl HermesStatus {
    pub fn local_default() -> Self {
        Self {
            environment_id: EnvironmentId::local(),
            online: true,
            host_rendezvous_locked: true,
            gateway_socket: "~/.nacson/run/gateway.sock".to_owned(),
            coordinator_profile: "nac-son coordinator (local)".to_owned(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InspectorEvent {
    TabChanged(InspectorTab),
    DiffLayoutChanged(DiffLayoutMode),
    FileSelected(String),
    HunkStageToggled {
        path: String,
        hunk_header: String,
        staged: bool,
    },
    ExpandFilePatchRequested(String),
    RefreshDiffRequested,
    ShowMoreRowsRequested {
        path: String,
        new_limit: usize,
    },
    ReplenishPtyCredits {
        bytes: usize,
    },
    NoticeDismissed,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InspectorChromeTokens {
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
    pub accent_bar_width: Pixels,
    pub header_font_px: Pixels,
    pub body_font_px: Pixels,
    pub badge_font_px: Pixels,
    pub code_font_px: Pixels,
    pub chrome_font: Font,
    pub chrome_bold_font: Font,
    pub tabular_font: Font,
    pub tabular_bold_font: Font,
}

impl InspectorChromeTokens {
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
            accent_bar_width: px(ACTIVE_ACCENT_BAR_PX),
            header_font_px: OpenCodePlexTheme::clamped_font_pixels(INSPECTOR_HEADER_FONT_PX),
            body_font_px: OpenCodePlexTheme::clamped_font_pixels(INSPECTOR_BODY_FONT_PX),
            badge_font_px: OpenCodePlexTheme::clamped_font_pixels(INSPECTOR_BADGE_FONT_PX),
            code_font_px: OpenCodePlexTheme::clamped_font_pixels(INSPECTOR_CODE_FONT_PX),
            chrome_font: chrome.to_gpui_font(FontWeight::NORMAL),
            chrome_bold_font: chrome.to_gpui_font(FontWeight::SEMIBOLD),
            tabular_font: chrome.to_gpui_tabular_font(FontWeight::NORMAL),
            tabular_bold_font: chrome.to_gpui_tabular_font(FontWeight::SEMIBOLD),
        }
    }
}

pub struct InspectorView {
    theme: OpenCodePlexTheme,
    active_tab: InspectorTab,
    controller: InspectorController,
    terminal: TerminalGridAdapter,
    hermes: HermesStatus,
    credit_flush_scheduled: bool,
    row_limits: HashMap<String, usize>,
}

impl EventEmitter<InspectorEvent> for InspectorView {}

impl InspectorView {
    pub fn new(
        theme: OpenCodePlexTheme,
        controller: InspectorController,
        terminal: TerminalGridAdapter,
        hermes: HermesStatus,
    ) -> Self {
        Self {
            theme,
            active_tab: InspectorTab::Diffs,
            controller,
            terminal,
            hermes,
            credit_flush_scheduled: false,
            row_limits: HashMap::new(),
        }
    }

    pub fn theme(&self) -> OpenCodePlexTheme {
        self.theme
    }

    pub fn set_theme(&mut self, theme: OpenCodePlexTheme) {
        self.theme = theme;
    }

    pub fn chrome_tokens(&self) -> InspectorChromeTokens {
        InspectorChromeTokens::from_theme(self.theme)
    }

    pub fn active_tab(&self) -> InspectorTab {
        self.active_tab
    }

    pub fn set_active_tab(&mut self, tab: InspectorTab) {
        self.active_tab = tab;
    }

    pub fn controller(&self) -> &InspectorController {
        &self.controller
    }

    pub fn controller_mut(&mut self) -> &mut InspectorController {
        &mut self.controller
    }

    pub fn terminal(&self) -> &TerminalGridAdapter {
        &self.terminal
    }

    pub fn terminal_mut(&mut self) -> &mut TerminalGridAdapter {
        &mut self.terminal
    }

    pub fn hermes(&self) -> &HermesStatus {
        &self.hermes
    }

    pub fn set_hermes(&mut self, hermes: HermesStatus) {
        self.hermes = hermes;
    }

    pub fn feed_pty_bytes(&mut self, chunk: &[u8]) -> bool {
        self.terminal.feed_bytes(chunk)
    }

    pub fn ingest_pty_chunk(&mut self, chunk: &[u8], cx: &mut Context<Self>) -> bool {
        let became_dirty = self.terminal.feed_bytes(chunk);
        if became_dirty {
            cx.notify();
        }
        became_dirty
    }

    pub fn visible_row_limit_for(&self, path: &str) -> usize {
        self.row_limits
            .get(path)
            .copied()
            .unwrap_or(MAX_RENDERED_DIFF_ROWS_STEP)
    }

    pub fn expand_rendered_rows(&mut self, path: &str) -> usize {
        let next = self
            .visible_row_limit_for(path)
            .saturating_add(MAX_RENDERED_DIFF_ROWS_STEP);
        self.row_limits.insert(path.to_owned(), next);
        next
    }

    pub fn complete_painted_pty_frame(&mut self, painted_bytes: usize) -> (usize, bool) {
        if !self.terminal.is_frame_dirty() {
            return (0, false);
        }
        self.terminal.complete_rendered_frame(painted_bytes)
    }

    pub fn flush_pty_frame_credits(&mut self) -> Option<usize> {
        if !self.terminal.is_frame_dirty() {
            return None;
        }
        let bytes = self.terminal.complete_frame_render();
        (bytes > 0).then_some(bytes)
    }

    fn render_tab_bar(
        &self,
        tokens: &InspectorChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let mut tabs = div().flex().flex_row().items_center().gap(px(4.0));
        for tab in InspectorTab::ALL {
            let active = self.active_tab == tab;
            tabs = tabs.child(render_pill_button(
                SharedString::from(format!("inspector-tab-{}", tab.label().to_lowercase())),
                SharedString::from(tab.label()),
                active,
                tokens,
                cx.listener(move |this, _event, _window, cx| {
                    this.active_tab = tab;
                    cx.emit(InspectorEvent::TabChanged(tab));
                    cx.notify();
                }),
            ));
        }

        let mut right = div().flex().flex_row().items_center().gap(px(6.0));
        if self.active_tab == InspectorTab::Diffs {
            let mode = self.controller.layout_mode();
            for candidate in [DiffLayoutMode::Unified, DiffLayoutMode::SideBySide] {
                right = right.child(render_pill_button(
                    SharedString::from(format!("inspector-diff-mode-{}", candidate.label())),
                    SharedString::from(candidate.label()),
                    mode == candidate,
                    tokens,
                    cx.listener(move |this, _event, _window, cx| {
                        this.controller.set_layout_mode(candidate);
                        cx.emit(InspectorEvent::DiffLayoutChanged(candidate));
                        cx.notify();
                    }),
                ));
            }
            right = right.child(render_pill_button(
                SharedString::from("inspector-diff-refresh"),
                SharedString::from("Refresh"),
                false,
                tokens,
                cx.listener(|_this, _event, _window, cx| {
                    cx.emit(InspectorEvent::RefreshDiffRequested);
                }),
            ));
        }

        div()
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .gap(px(8.0))
            .px(px(10.0))
            .py(px(8.0))
            .bg(tokens.surface_1)
            .border_b(tokens.hairline_width)
            .border_color(tokens.hairline)
            .child(tabs)
            .child(right)
    }

    fn render_notice(
        &self,
        notice: &InspectorNotice,
        tokens: &InspectorChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let accent = match notice.severity {
            NoticeSeverity::Info => tokens.info,
            NoticeSeverity::Warning => tokens.warning,
            NoticeSeverity::Error => tokens.danger,
        };
        div()
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .gap(px(8.0))
            .px(px(10.0))
            .py(px(6.0))
            .bg(tokens.surface_2)
            .border_b(tokens.hairline_width)
            .border_l(tokens.accent_bar_width)
            .border_color(accent)
            .child(
                div()
                    .font(tokens.chrome_font.clone())
                    .text_size(tokens.body_font_px)
                    .text_color(tokens.ink)
                    .child(notice.message.clone()),
            )
            .child(render_pill_button(
                SharedString::from("inspector-notice-dismiss"),
                SharedString::from("Dismiss"),
                false,
                tokens,
                cx.listener(|this, _event, _window, cx| {
                    this.controller.clear_notice();
                    cx.emit(InspectorEvent::NoticeDismissed);
                    cx.notify();
                }),
            ))
    }

    fn render_diffs_tab(
        &self,
        tokens: &InspectorChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let file_count = self.controller.files().len();
        let staged_count = self.controller.staged_hunk_count();

        let mut list = div()
            .id(SharedString::from("inspector-file-list"))
            .flex()
            .flex_col()
            .w(px(INSPECTOR_FILE_LIST_WIDTH_PX))
            .flex_shrink_0()
            .min_h_0()
            .overflow_y_scroll()
            .bg(tokens.surface_1)
            .border_r(tokens.hairline_width)
            .border_color(tokens.hairline)
            .child(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .justify_between()
                    .px(px(10.0))
                    .py(px(6.0))
                    .border_b(tokens.hairline_width)
                    .border_color(tokens.hairline)
                    .font(tokens.tabular_bold_font.clone())
                    .text_size(tokens.badge_font_px)
                    .text_color(tokens.muted_ink)
                    .child(format!("FILES ({file_count})"))
                    .child(format!("STAGED {staged_count}")),
            );

        for file in self.controller.files() {
            let selected = self.controller.selected_file() == Some(file.entry.path.as_str());
            let path = file.entry.path.clone();
            list = list.child(render_file_row(&file.entry, selected, tokens, cx.listener(
                move |this, _event, _window, cx| {
                    this.controller.select_file(Some(path.clone()));
                    cx.emit(InspectorEvent::FileSelected(path.clone()));
                    cx.notify();
                },
            )));
        }

        let detail = match self.controller.selected_file_state() {
            Some(file) => self.render_file_detail(file, tokens, cx).into_any_element(),
            None => div()
                .flex_1()
                .p(px(12.0))
                .font(tokens.chrome_font.clone())
                .text_size(tokens.body_font_px)
                .text_color(tokens.muted_ink)
                .child("No changed files in snapshot.")
                .into_any_element(),
        };

        div()
            .flex()
            .flex_row()
            .flex_1()
            .min_h_0()
            .child(list)
            .child(detail)
    }

    fn render_file_detail(
        &self,
        file: &DiffFileViewState,
        tokens: &InspectorChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let mode = self.controller.layout_mode();
        let entry = &file.entry;
        let path_for_header = entry.path.clone();

        let mut header_badges = div().flex().flex_row().items_center().gap(px(6.0));
        header_badges = header_badges
            .child(render_badge(
                format!("+{}", entry.added),
                tokens.success,
                tokens,
                true,
            ))
            .child(render_badge(
                format!("-{}", entry.removed),
                tokens.danger,
                tokens,
                true,
            ));
        if entry.binary {
            header_badges = header_badges.child(render_badge("BINARY", tokens.warning, tokens, false));
        }
        if entry.capped {
            header_badges = header_badges.child(render_badge(">256 KiB", tokens.warning, tokens, false));
        }

        let mut panel = div()
            .id(SharedString::from("inspector-diff-detail"))
            .flex()
            .flex_col()
            .flex_1()
            .min_w_0()
            .min_h_0()
            .overflow_y_scroll()
            .bg(tokens.canvas)
            .child(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .justify_between()
                    .gap(px(8.0))
                    .px(px(10.0))
                    .py(px(6.0))
                    .bg(tokens.surface_2)
                    .border_b(tokens.hairline_width)
                    .border_color(tokens.hairline)
                    .child(
                        div()
                            .truncate()
                            .font(tokens.chrome_bold_font.clone())
                            .text_size(tokens.header_font_px)
                            .text_color(tokens.ink)
                            .child(path_for_header),
                    )
                    .child(header_badges),
            );

        if entry.binary {
            return panel.child(
                div()
                    .p(px(12.0))
                    .font(tokens.chrome_font.clone())
                    .text_size(tokens.body_font_px)
                    .text_color(tokens.muted_ink)
                    .child("Binary file diff omitted."),
            );
        }

        if entry.capped {
            let expand_path = entry.path.clone();
            let size_label = format_byte_size(entry.byte_len);
            return panel.child(
                div()
                    .flex()
                    .flex_col()
                    .items_start()
                    .gap(px(8.0))
                    .p(px(12.0))
                    .child(
                        div()
                            .font(tokens.chrome_font.clone())
                            .text_size(tokens.body_font_px)
                            .text_color(tokens.muted_ink)
                            .child(format!(
                                "Inline patch capped at 256 KiB (full size {size_label})."
                            )),
                    )
                    .child(render_pill_button(
                        SharedString::from(format!("inspector-expand-{}", entry.path)),
                        SharedString::from(format!("Expand full patch ({size_label})")),
                        true,
                        tokens,
                        cx.listener(move |_this, _event, _window, cx| {
                            cx.emit(InspectorEvent::ExpandFilePatchRequested(
                                expand_path.clone(),
                            ));
                        }),
                    )),
            );
        }

        if !file.hunks.is_empty() {
            let mut remaining_budget = self.visible_row_limit_for(&entry.path);
            let mut hidden_rows = 0usize;

            for (idx, hunk) in file.hunks.iter().enumerate() {
                let rows = hunk.rows_for_mode(mode);
                if remaining_budget == 0 {
                    hidden_rows = hidden_rows.saturating_add(rows.len());
                    continue;
                }
                let take = rows.len().min(remaining_budget);
                remaining_budget -= take;
                hidden_rows = hidden_rows.saturating_add(rows.len() - take);

                let staged = self.controller.is_hunk_staged(&entry.path, &hunk.header);
                let toggle_path = entry.path.clone();
                let toggle_header = hunk.header.clone();

                let mut hunk_box = div()
                    .flex()
                    .flex_col()
                    .border_b(tokens.hairline_width)
                    .border_color(tokens.hairline)
                    .child(
                        div()
                            .flex()
                            .flex_row()
                            .items_center()
                            .justify_between()
                            .gap(px(8.0))
                            .px(px(10.0))
                            .py(px(4.0))
                            .bg(tokens.surface_1)
                            .border_b(tokens.hairline_width)
                            .border_color(tokens.hairline)
                            .child(
                                div()
                                    .truncate()
                                    .font(tokens.tabular_font.clone())
                                    .text_size(tokens.code_font_px)
                                    .text_color(tokens.muted_ink)
                                    .child(hunk.header.clone()),
                            )
                            .child(render_pill_button(
                                SharedString::from(format!(
                                    "inspector-hunk-stage-{}-{idx}",
                                    entry.path
                                )),
                                SharedString::from(if staged { "Staged" } else { "Stage" }),
                                staged,
                                tokens,
                                cx.listener(move |this, _event, _window, cx| {
                                    let now_staged = this
                                        .controller
                                        .toggle_hunk_staged(&toggle_path, &toggle_header);
                                    cx.emit(InspectorEvent::HunkStageToggled {
                                        path: toggle_path.clone(),
                                        hunk_header: toggle_header.clone(),
                                        staged: now_staged,
                                    });
                                    cx.notify();
                                }),
                            )),
                    );

                for row in &rows[..take] {
                    hunk_box = hunk_box.child(render_diff_row(row, mode, tokens));
                }
                panel = panel.child(hunk_box);
            }

            if hidden_rows > 0 {
                let more_path = entry.path.clone();
                let step = hidden_rows.min(MAX_RENDERED_DIFF_ROWS_STEP);
                panel = panel.child(
                    div()
                        .flex()
                        .flex_row()
                        .items_center()
                        .justify_center()
                        .p(px(10.0))
                        .child(render_pill_button(
                            SharedString::from(format!("inspector-show-more-rows-{}", entry.path)),
                            SharedString::from(format!(
                                "Show more rows (+{step} / {hidden_rows} remaining)"
                            )),
                            false,
                            tokens,
                            cx.listener(move |this, _event, _window, cx| {
                                let new_limit = this.expand_rendered_rows(&more_path);
                                cx.emit(InspectorEvent::ShowMoreRowsRequested {
                                    path: more_path.clone(),
                                    new_limit,
                                });
                                cx.notify();
                            }),
                        )),
                );
            }
            return panel;
        }

        panel.child(
            div()
                .p(px(12.0))
                .font(tokens.chrome_font.clone())
                .text_size(tokens.body_font_px)
                .text_color(tokens.muted_ink)
                .child("No diff hunks in patch."),
        )
    }

    fn render_pty_tab(&self, tokens: &InspectorChromeTokens) -> impl IntoElement {
        let lines = self.terminal.visible_lines();
        let (cursor_col, cursor_row) = self.terminal.cursor_position();
        let used = format_byte_size(self.terminal.scrollback_bytes_estimate() as u64);
        let cap = format_byte_size(PTY_RING_BUFFER_BYTES as u64);
        let pending = self.terminal.pending_replenish_bytes();
        let credited = self.terminal.total_replenished_bytes();

        let status_bar = div()
            .flex()
            .flex_row()
            .flex_wrap()
            .items_center()
            .justify_between()
            .gap(px(8.0))
            .px(px(10.0))
            .py(px(6.0))
            .bg(tokens.surface_2)
            .border_b(tokens.hairline_width)
            .border_color(tokens.hairline)
            .font(tokens.tabular_font.clone())
            .text_size(tokens.badge_font_px)
            .text_color(tokens.muted_ink)
            .child(format!(
                "{}x{} · cursor ({cursor_col},{cursor_row})",
                self.terminal.cols(),
                self.terminal.rows()
            ))
            .child(format!(
                "scrollback {used}/{cap} · pending {pending} B · credited {credited} B"
            ));

        let mut viewport = div()
            .id(SharedString::from("inspector-pty-viewport"))
            .flex()
            .flex_col()
            .flex_1()
            .min_h_0()
            .overflow_y_scroll()
            .p(px(10.0))
            .bg(tokens.canvas)
            .font(tokens.chrome_font.clone())
            .text_size(tokens.code_font_px)
            .text_color(tokens.ink);

        for line in lines {
            viewport = viewport.child(
                div()
                    .whitespace_nowrap()
                    .child(if line.is_empty() { " ".to_owned() } else { line }),
            );
        }

        div()
            .flex()
            .flex_col()
            .flex_1()
            .min_h_0()
            .child(status_bar)
            .child(viewport)
    }

    fn render_hermes_tab(&self, tokens: &InspectorChromeTokens) -> impl IntoElement {
        let env_badge = if self.hermes.online {
            ("ONLINE", tokens.success)
        } else {
            (OFFLINE_CACHE_BADGE, tokens.warning)
        };
        let lock_badge = if self.hermes.host_rendezvous_locked {
            ("LOCKED", tokens.success)
        } else {
            ("UNLOCKED", tokens.warning)
        };

        div()
            .flex()
            .flex_col()
            .flex_1()
            .gap(px(8.0))
            .p(px(12.0))
            .bg(tokens.canvas)
            .child(render_status_row(
                "Environment",
                self.hermes.environment_id.as_str(),
                Some(env_badge),
                tokens,
            ))
            .child(render_status_row(
                "host_rendezvous",
                if self.hermes.host_rendezvous_locked {
                    "Single-owner rendezvous lock held"
                } else {
                    "Lock unavailable or released"
                },
                Some(lock_badge),
                tokens,
            ))
            .child(render_status_row(
                "gateway.sock",
                &self.hermes.gateway_socket,
                None,
                tokens,
            ))
            .child(render_status_row(
                "Coordinator profile",
                &self.hermes.coordinator_profile,
                None,
                tokens,
            ))
    }
}

impl Render for InspectorView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let tokens = self.chrome_tokens();

        if self.active_tab == InspectorTab::Pty
            && self.terminal.is_frame_dirty()
            && !self.credit_flush_scheduled
        {
            self.credit_flush_scheduled = true;
            let painted_bytes = self.terminal.mark_frame_painted();
            cx.on_next_frame(window, move |this, _window, cx| {
                this.credit_flush_scheduled = false;
                let (drained, has_remaining) = this.complete_painted_pty_frame(painted_bytes);
                if drained > 0 {
                    cx.emit(InspectorEvent::ReplenishPtyCredits { bytes: drained });
                }
                if has_remaining {
                    cx.notify();
                }
            });
        }

        let mut root = div()
            .flex()
            .flex_col()
            .size_full()
            .bg(tokens.surface_1)
            .border_l(tokens.hairline_width)
            .border_color(tokens.hairline)
            .child(self.render_tab_bar(&tokens, cx));

        if let Some(notice) = self.controller.notice() {
            root = root.child(self.render_notice(notice, &tokens, cx));
        }

        match self.active_tab {
            InspectorTab::Diffs => root.child(self.render_diffs_tab(&tokens, cx)),
            InspectorTab::Pty => root.child(self.render_pty_tab(&tokens)),
            InspectorTab::Hermes => root.child(self.render_hermes_tab(&tokens)),
        }
    }
}
