use gpui::{
    Context, Focusable, FontWeight, InteractiveElement, IntoElement, ParentElement, SharedString,
    StatefulInteractiveElement, Styled, div, px, rgba,
};

use crate::theme::{FontMode, OpenCodePlexTheme, ThemePolarity};

use super::actions::render_bar_button;
use super::palette::filter_palette;
use super::view::WorkspaceView;
use super::{PALETTE_META_FONT_PX, PALETTE_TITLE_FONT_PX, WORKSPACE_BAR_FONT_PX, WorkspaceLayout};

const PALETTE_MODAL_WIDTH_PX: f32 = 560.0;
const PALETTE_LIST_MAX_HEIGHT_PX: f32 = 360.0;

pub(super) fn render_top_bar(
    view: &WorkspaceView,
    theme: OpenCodePlexTheme,
    cx: &mut Context<WorkspaceView>,
) -> impl IntoElement {
    let state = view.state();
    let polarity_label = match state.polarity {
        ThemePolarity::Paper => "Paper",
        ThemePolarity::Charcoal => "Charcoal",
    };
    let font_label = match state.font_mode {
        FontMode::PlexSeries => "Plex Series",
        FontMode::PurePlexMono => "Plex Mono",
    };
    let popouts = view.registry().active_popout_count();

    let mut left = div()
        .flex()
        .flex_row()
        .items_center()
        .gap(px(8.0))
        .min_w_0()
        .child(
            div()
                .flex_shrink_0()
                .font(theme.chrome_font().to_gpui_font(FontWeight::SEMIBOLD))
                .text_size(OpenCodePlexTheme::clamped_font_pixels(WORKSPACE_BAR_FONT_PX))
                .text_color(theme.ink_color())
                .child("NAC-SON"),
        )
        .child(
            div()
                .flex_shrink_0()
                .px(px(6.0))
                .py(px(1.0))
                .rounded(theme.corner_radius())
                .bg(theme.surface_2_color())
                .border_1()
                .border_color(theme.hairline_color())
                .font(theme.chrome_font().to_gpui_font(FontWeight::NORMAL))
                .text_size(OpenCodePlexTheme::clamped_font_pixels(WORKSPACE_BAR_FONT_PX))
                .text_color(theme.muted_ink_color())
                .child(state.layout.label()),
        );

    if let Some(active) = &state.selected_thread {
        left = left.child(
            div()
                .truncate()
                .font(theme.chrome_font().to_gpui_font(FontWeight::NORMAL))
                .text_size(OpenCodePlexTheme::clamped_font_pixels(WORKSPACE_BAR_FONT_PX))
                .text_color(theme.muted_ink_color())
                .child(active.to_string()),
        );
    }

    if popouts > 0 {
        left = left.child(
            div()
                .flex_shrink_0()
                .px(px(6.0))
                .py(px(1.0))
                .rounded(theme.corner_radius())
                .bg(theme.surface_2_color())
                .border_1()
                .border_color(theme.hairline_color())
                .font(
                    theme
                        .chrome_font()
                        .to_gpui_tabular_font(FontWeight::SEMIBOLD),
                )
                .text_size(OpenCodePlexTheme::clamped_font_pixels(WORKSPACE_BAR_FONT_PX))
                .text_color(theme.info_color())
                .child(format!("{popouts} pop-out")),
        );
    }

    let right = div()
        .flex()
        .flex_row()
        .flex_shrink_0()
        .items_center()
        .gap(px(4.0))
        .child(render_bar_button(
            "workspace-palette-btn",
            "Palette (Ctrl+K)",
            state.palette_open,
            theme,
            cx.listener(|this, _event, window, cx| {
                this.toggle_palette_from_chrome(window, cx);
            }),
        ))
        .child(render_bar_button(
            "workspace-polarity-btn",
            polarity_label,
            false,
            theme,
            cx.listener(|this, _event, _window, cx| {
                this.toggle_polarity_from_chrome(cx);
            }),
        ))
        .child(render_bar_button(
            "workspace-font-btn",
            font_label,
            false,
            theme,
            cx.listener(|this, _event, _window, cx| {
                this.toggle_font_from_chrome(cx);
            }),
        ))
        .child(render_bar_button(
            "workspace-layout-btn",
            state.layout.label(),
            state.layout == WorkspaceLayout::TwoPaneFocused,
            theme,
            cx.listener(|this, _event, _window, cx| {
                this.toggle_layout_from_chrome(cx);
            }),
        ))
        .child(render_bar_button(
            "workspace-popout-btn",
            "Pop out",
            false,
            theme,
            cx.listener(|this, _event, _window, cx| {
                this.popout_active_thread(cx);
            }),
        ));

    div()
        .flex()
        .flex_row()
        .items_center()
        .justify_between()
        .gap(px(8.0))
        .px(px(12.0))
        .py(px(6.0))
        .bg(theme.surface_1_color())
        .border_b(OpenCodePlexTheme::hairline_width())
        .border_color(theme.hairline_color())
        .child(left)
        .child(right)
}

pub(super) fn render_palette_overlay(
    view: &WorkspaceView,
    theme: OpenCodePlexTheme,
    cx: &mut Context<WorkspaceView>,
) -> impl IntoElement {
    let state = view.state();
    let items = view.palette_items();
    let filtered = filter_palette(&state.palette_query, &items);
    let selected_pos = state.palette_selected.min(filtered.len().saturating_sub(1));

    let backdrop = div()
        .id("palette-backdrop")
        .absolute()
        .inset_0()
        .bg(rgba(0x1614_1488))
        .on_click(cx.listener(|this, _event, window, cx| {
            this.close_palette_and_focus_timeline(window, cx);
        }));

    let query_row = div()
        .flex()
        .flex_row()
        .items_center()
        .justify_between()
        .gap(px(8.0))
        .px(px(12.0))
        .py(px(10.0))
        .bg(theme.canvas_color())
        .border_b(OpenCodePlexTheme::hairline_width())
        .border_color(theme.hairline_color())
        .child(
            div()
                .flex_1()
                .min_w_0()
                .truncate()
                .font(theme.chrome_font().to_gpui_font(FontWeight::NORMAL))
                .text_size(OpenCodePlexTheme::clamped_font_pixels(PALETTE_TITLE_FONT_PX))
                .text_color(if state.palette_query.is_empty() {
                    theme.muted_ink_color()
                } else {
                    theme.ink_color()
                })
                .child(if state.palette_query.is_empty() {
                    "Type a command or thread name...".to_owned()
                } else {
                    state.palette_query.clone()
                }),
        )
        .child(
            div()
                .flex_shrink_0()
                .font(theme.chrome_font().to_gpui_font(FontWeight::NORMAL))
                .text_size(OpenCodePlexTheme::clamped_font_pixels(PALETTE_META_FONT_PX))
                .text_color(theme.muted_ink_color())
                .child("ESC"),
        );

    let mut list = div()
        .id("palette-results-list")
        .flex()
        .flex_col()
        .max_h(px(PALETTE_LIST_MAX_HEIGHT_PX))
        .overflow_y_scroll();

    if filtered.is_empty() {
        list = list.child(
            div()
                .px(px(12.0))
                .py(px(14.0))
                .font(theme.chrome_font().to_gpui_font(FontWeight::NORMAL))
                .text_size(OpenCodePlexTheme::clamped_font_pixels(PALETTE_META_FONT_PX))
                .text_color(theme.muted_ink_color())
                .child("No matching commands or threads."),
        );
    } else {
        for (pos, item_idx) in filtered.iter().enumerate() {
            let item = &items[*item_idx];
            let active = pos == selected_pos;
            let action = item.action.clone();
            let mut row = div()
                .id(SharedString::from(format!("palette-item-{}", item.id)))
                .cursor_pointer()
                .flex()
                .flex_row()
                .items_center()
                .justify_between()
                .gap(px(8.0))
                .pl(px(9.0))
                .pr(px(12.0))
                .py(px(8.0))
                .bg(if active {
                    theme.surface_3_color()
                } else {
                    theme.surface_1_color()
                })
                .border_l(OpenCodePlexTheme::active_accent_bar_width())
                .border_b(OpenCodePlexTheme::hairline_width())
                .border_color(if active {
                    theme.ink_color()
                } else {
                    rgba(0x0000_0000)
                })
                .hover(|style| {
                    if active {
                        style
                    } else {
                        style.bg(theme.surface_2_color())
                    }
                })
                .on_click(cx.listener(move |this, _event, window, cx| {
                    this.execute_palette_action(action.clone(), cx);
                    let tl_focus = this.timeline().read_with(cx, |tl, app| tl.focus_handle(app));
                    window.focus(&tl_focus, cx);
                    cx.notify();
                }))
                .child(
                    div()
                        .flex()
                        .flex_row()
                        .items_center()
                        .gap(px(8.0))
                        .min_w_0()
                        .child(
                            div()
                                .flex_shrink_0()
                                .px(px(5.0))
                                .py(px(1.0))
                                .rounded(theme.corner_radius())
                                .bg(theme.surface_2_color())
                                .border_1()
                                .border_color(theme.hairline_color())
                                .font(theme.chrome_font().to_gpui_font(FontWeight::SEMIBOLD))
                                .text_size(OpenCodePlexTheme::clamped_font_pixels(
                                    PALETTE_META_FONT_PX,
                                ))
                                .text_color(theme.muted_ink_color())
                                .child(item.category.clone()),
                        )
                        .child(
                            div()
                                .truncate()
                                .font(theme.chrome_font().to_gpui_font(if active {
                                    FontWeight::SEMIBOLD
                                } else {
                                    FontWeight::NORMAL
                                }))
                                .text_size(OpenCodePlexTheme::clamped_font_pixels(
                                    PALETTE_TITLE_FONT_PX,
                                ))
                                .text_color(theme.ink_color())
                                .child(item.label.clone()),
                        ),
                );
            if let Some(hint) = &item.shortcut_hint {
                row = row.child(
                    div()
                        .flex_shrink_0()
                        .font(theme.chrome_font().to_gpui_font(FontWeight::NORMAL))
                        .text_size(OpenCodePlexTheme::clamped_font_pixels(PALETTE_META_FONT_PX))
                        .text_color(theme.muted_ink_color())
                        .child(hint.clone()),
                );
            }
            list = list.child(row);
        }
    }

    let card = div()
        .flex()
        .flex_col()
        .w(px(PALETTE_MODAL_WIDTH_PX))
        .max_w_full()
        .rounded(theme.corner_radius())
        .bg(theme.surface_1_color())
        .border_1()
        .border_color(theme.focus_border_color())
        .overflow_hidden()
        .child(query_row)
        .child(list);

    div()
        .absolute()
        .inset_0()
        .flex()
        .flex_col()
        .items_center()
        .justify_start()
        .pt(px(72.0))
        .px(px(16.0))
        .child(backdrop)
        .child(div().relative().child(card))
}
