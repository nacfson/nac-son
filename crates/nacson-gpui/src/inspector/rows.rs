use gpui::{
    InteractiveElement, IntoElement, ParentElement, Rgba, SharedString,
    StatefulInteractiveElement, Styled, Window, div, px,
};
use nacson_proto::DiffFileEntry;

use super::diff::{AlignedDiffRow, DiffLayoutMode, DiffRowKind};
use super::view::InspectorChromeTokens;

pub(super) fn render_pill_button(
    id: SharedString,
    label: SharedString,
    active: bool,
    tokens: &InspectorChromeTokens,
    on_click: impl Fn(&gpui::ClickEvent, &mut Window, &mut gpui::App) + 'static,
) -> impl IntoElement {
    let (bg, fg, border) = if active {
        (tokens.primary, tokens.canvas, tokens.primary)
    } else {
        (tokens.surface_2, tokens.ink, tokens.hairline)
    };
    div()
        .id(id)
        .cursor_pointer()
        .flex_shrink_0()
        .px(px(8.0))
        .py(px(3.0))
        .rounded(tokens.corner_radius)
        .bg(bg)
        .border_1()
        .border_color(border)
        .font(tokens.chrome_bold_font.clone())
        .text_size(tokens.badge_font_px)
        .text_color(fg)
        .on_click(on_click)
        .child(label)
}

pub(super) fn render_badge(
    label: impl Into<SharedString>,
    accent: Rgba,
    tokens: &InspectorChromeTokens,
    tabular: bool,
) -> impl IntoElement {
    let font = if tabular {
        tokens.tabular_bold_font.clone()
    } else {
        tokens.chrome_bold_font.clone()
    };
    div()
        .flex_shrink_0()
        .px(px(6.0))
        .py(px(2.0))
        .rounded(tokens.corner_radius)
        .bg(tokens.surface_2)
        .border_1()
        .border_color(tokens.hairline)
        .font(font)
        .text_size(tokens.badge_font_px)
        .text_color(accent)
        .child(label.into())
}

pub(super) fn render_file_row(
    entry: &DiffFileEntry,
    selected: bool,
    tokens: &InspectorChromeTokens,
    on_click: impl Fn(&gpui::ClickEvent, &mut Window, &mut gpui::App) + 'static,
) -> impl IntoElement {
    let bg = if selected {
        tokens.surface_3
    } else {
        tokens.surface_1
    };
    let left_border = if selected {
        tokens.accent_bar_width
    } else {
        px(0.0)
    };
    let mut meta = div()
        .flex()
        .flex_row()
        .items_center()
        .gap(px(6.0))
        .font(tokens.tabular_font.clone())
        .text_size(tokens.badge_font_px);
    meta = meta
        .child(
            div()
                .text_color(tokens.success)
                .child(format!("+{}", entry.added)),
        )
        .child(
            div()
                .text_color(tokens.danger)
                .child(format!("-{}", entry.removed)),
        );
    if entry.binary {
        meta = meta.child(div().text_color(tokens.warning).child("BIN"));
    } else if entry.capped {
        meta = meta.child(div().text_color(tokens.warning).child(">256K"));
    }

    div()
        .id(SharedString::from(format!("inspector-file-{}", entry.path)))
        .cursor_pointer()
        .flex()
        .flex_col()
        .gap(px(2.0))
        .px(px(10.0))
        .py(px(6.0))
        .bg(bg)
        .border_b(tokens.hairline_width)
        .border_l(left_border)
        .border_color(if selected {
            tokens.primary
        } else {
            tokens.hairline
        })
        .on_click(on_click)
        .child(
            div()
                .truncate()
                .font(tokens.chrome_font.clone())
                .text_size(tokens.body_font_px)
                .text_color(tokens.ink)
                .child(entry.path.clone()),
        )
        .child(meta)
}

pub(super) fn render_diff_row(
    row: &AlignedDiffRow,
    mode: DiffLayoutMode,
    tokens: &InspectorChromeTokens,
) -> impl IntoElement {
    let (left_accent, right_accent, marker) = match row.kind {
        DiffRowKind::Context => (tokens.muted_ink, tokens.muted_ink, " "),
        DiffRowKind::Modified => (tokens.danger, tokens.success, "~"),
        DiffRowKind::Added => (tokens.muted_ink, tokens.success, "+"),
        DiffRowKind::Removed => (tokens.danger, tokens.muted_ink, "-"),
    };

    match mode {
        DiffLayoutMode::Unified => {
            let text_color = match row.kind {
                DiffRowKind::Added => tokens.success,
                DiffRowKind::Removed => tokens.danger,
                DiffRowKind::Modified => tokens.info,
                DiffRowKind::Context => tokens.ink,
            };
            let line_text = row
                .right_text
                .as_deref()
                .or(row.left_text.as_deref())
                .unwrap_or("");
            div()
                .flex()
                .flex_row()
                .items_start()
                .gap(px(8.0))
                .px(px(8.0))
                .py(px(1.0))
                .bg(if row.kind == DiffRowKind::Context {
                    tokens.canvas
                } else {
                    tokens.surface_2
                })
                .child(line_num_cell(row.left_line, tokens))
                .child(line_num_cell(row.right_line, tokens))
                .child(
                    div()
                        .font(tokens.chrome_bold_font.clone())
                        .text_size(tokens.code_font_px)
                        .text_color(text_color)
                        .child(marker),
                )
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .font(tokens.chrome_font.clone())
                        .text_size(tokens.code_font_px)
                        .text_color(text_color)
                        .child(line_text.to_owned()),
                )
                .into_any_element()
        }
        DiffLayoutMode::SideBySide => div()
            .flex()
            .flex_row()
            .border_b(tokens.hairline_width)
            .border_color(tokens.hairline)
            .child(split_side_cell(
                row.left_line,
                row.left_text.as_deref(),
                left_accent,
                matches!(row.kind, DiffRowKind::Removed | DiffRowKind::Modified),
                tokens,
            ))
            .child(
                div()
                    .w(tokens.hairline_width)
                    .flex_shrink_0()
                    .bg(tokens.hairline),
            )
            .child(split_side_cell(
                row.right_line,
                row.right_text.as_deref(),
                right_accent,
                matches!(row.kind, DiffRowKind::Added | DiffRowKind::Modified),
                tokens,
            ))
            .into_any_element(),
    }
}

fn line_num_cell(num: Option<u32>, tokens: &InspectorChromeTokens) -> impl IntoElement {
    div()
        .w(px(36.0))
        .flex_shrink_0()
        .font(tokens.tabular_font.clone())
        .text_size(tokens.code_font_px)
        .text_color(tokens.muted_ink)
        .child(num.map_or_else(String::new, |n| n.to_string()))
}

fn split_side_cell(
    line_num: Option<u32>,
    text: Option<&str>,
    accent: Rgba,
    changed: bool,
    tokens: &InspectorChromeTokens,
) -> impl IntoElement {
    div()
        .flex()
        .flex_row()
        .flex_1()
        .min_w_0()
        .gap(px(6.0))
        .px(px(6.0))
        .py(px(1.0))
        .bg(if changed {
            tokens.surface_2
        } else {
            tokens.canvas
        })
        .child(line_num_cell(line_num, tokens))
        .child(
            div()
                .flex_1()
                .min_w_0()
                .font(tokens.chrome_font.clone())
                .text_size(tokens.code_font_px)
                .text_color(if changed { accent } else { tokens.ink })
                .child(text.unwrap_or("").to_owned()),
        )
}

pub(super) fn render_status_row(
    label: &str,
    value: &str,
    badge: Option<(&'static str, Rgba)>,
    tokens: &InspectorChromeTokens,
) -> impl IntoElement {
    let mut header = div()
        .flex()
        .flex_row()
        .items_center()
        .justify_between()
        .gap(px(8.0))
        .child(
            div()
                .font(tokens.chrome_bold_font.clone())
                .text_size(tokens.badge_font_px)
                .text_color(tokens.muted_ink)
                .child(label.to_owned()),
        );
    if let Some((text, color)) = badge {
        header = header.child(render_badge(text, color, tokens, false));
    }

    div()
        .flex()
        .flex_col()
        .gap(px(4.0))
        .p(px(10.0))
        .rounded(tokens.corner_radius)
        .bg(tokens.surface_2)
        .border_1()
        .border_color(tokens.hairline)
        .child(header)
        .child(
            div()
                .font(tokens.chrome_font.clone())
                .text_size(tokens.body_font_px)
                .text_color(tokens.ink)
                .child(value.to_owned()),
        )
}
