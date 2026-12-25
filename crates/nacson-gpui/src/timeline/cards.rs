use gpui::{
    Context, InteractiveElement, IntoElement, ParentElement, Rgba, SharedString,
    StatefulInteractiveElement, Styled, Window, div, px,
};
use nacson_proto::{
    SeqCursor, TimelineEvent, TimelineEventBody, TriggerSource, WorkerMail,
};

use super::controller::driver_label;
use super::mentions::{TextSegment, format_u64_grouped, split_prose_and_callouts};
use super::view::{TimelineChromeTokens, TimelineView, TimelineViewEvent, UserThreadAction};

impl TimelineView {
    pub(super) fn render_event_card(
        &self,
        event: &TimelineEvent,
        tokens: &TimelineChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let seq_label = format!("#{}", event.seq);
        match &event.body {
            TimelineEventBody::ThreadCreated {
                title,
                kind,
                provenance,
            } => {
                let mut row = div()
                    .flex()
                    .flex_row()
                    .flex_wrap()
                    .items_center()
                    .gap(px(8.0))
                    .child(render_badge(seq_label, tokens.muted_ink, tokens))
                    .child(
                        div()
                            .font(tokens.chrome_bold_font.clone())
                            .text_size(tokens.meta_font_px)
                            .text_color(tokens.ink)
                            .child(format!("Created {title}")),
                    )
                    .child(self.render_kind_chip(kind, tokens));
                if let Some(prov) = provenance {
                    let parent = prov.parent_thread.clone();
                    row = row.child(render_jump_chip(
                        SharedString::from(format!("timeline-created-parent-{}", event.seq)),
                        SharedString::from(format!("parent {parent}")),
                        tokens,
                        cx.listener(move |_this, _event, _window, cx| {
                            cx.emit(TimelineViewEvent::JumpToThread(parent.clone()));
                        }),
                    ));
                }
                row.into_any_element()
            }
            TimelineEventBody::PromptAppended {
                text,
                trigger_source,
            } => div()
                .flex()
                .flex_col()
                .gap(px(6.0))
                .p(px(10.0))
                .rounded(tokens.corner_radius)
                .bg(tokens.surface_2)
                .border_1()
                .border_color(tokens.hairline)
                .child(
                    div()
                        .flex()
                        .flex_row()
                        .items_center()
                        .gap(px(6.0))
                        .child(render_badge(seq_label, tokens.muted_ink, tokens))
                        .child(render_badge(
                            trigger_label(*trigger_source).to_owned(),
                            tokens.info,
                            tokens,
                        )),
                )
                .child(
                    div()
                        .font(tokens.prose_font.clone())
                        .text_size(tokens.body_font_px)
                        .text_color(tokens.ink)
                        .child(text.clone()),
                )
                .into_any_element(),
            TimelineEventBody::AssistantDelta { text } => {
                let mut card = div()
                    .flex()
                    .flex_col()
                    .gap(px(6.0))
                    .p(px(10.0))
                    .rounded(tokens.corner_radius)
                    .bg(tokens.canvas)
                    .border_1()
                    .border_color(tokens.hairline)
                    .child(render_badge(seq_label, tokens.muted_ink, tokens));
                for segment in split_prose_and_callouts(text) {
                    match segment {
                        TextSegment::Prose(body) => {
                            card = card.child(
                                div()
                                    .font(tokens.prose_font.clone())
                                    .text_size(tokens.body_font_px)
                                    .text_color(tokens.ink)
                                    .child(body),
                            );
                        }
                        TextSegment::Callout(body) => {
                            card = card.child(
                                div()
                                    .px(px(10.0))
                                    .py(px(6.0))
                                    .rounded(tokens.corner_radius)
                                    .bg(tokens.surface_2)
                                    .border_l(tokens.hairline_width)
                                    .border_color(tokens.focus_border)
                                    .font(tokens.callout_font.clone())
                                    .text_size(tokens.callout_font_px)
                                    .text_color(tokens.ink)
                                    .child(body),
                            );
                        }
                    }
                }
                card.into_any_element()
            }
            TimelineEventBody::GateRequested { gate_id, question } => {
                self.render_gate_card(event.seq, gate_id, question, tokens, cx)
                    .into_any_element()
            }
            TimelineEventBody::GateResolved {
                gate_id,
                approved,
                answer,
            } => {
                let (status, color) = if *approved {
                    ("APPROVED", tokens.success)
                } else {
                    ("DENIED", tokens.danger)
                };
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(6.0))
                    .child(render_badge(seq_label, tokens.muted_ink, tokens))
                    .child(render_badge(format!("{status} {gate_id}"), color, tokens))
                    .child(
                        div()
                            .font(tokens.chrome_font.clone())
                            .text_size(tokens.meta_font_px)
                            .text_color(tokens.muted_ink)
                            .child(answer.clone().unwrap_or_default()),
                    )
                    .into_any_element()
            }
            TimelineEventBody::WorkerMailReceived { mail } => {
                self.render_worker_mail_card(event.seq, mail, tokens, cx)
                    .into_any_element()
            }
            TimelineEventBody::ThreadRotated { successor } => {
                let target = successor.clone();
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(8.0))
                    .p(px(8.0))
                    .rounded(tokens.corner_radius)
                    .bg(tokens.surface_2)
                    .border_1()
                    .border_color(tokens.info)
                    .child(render_badge(seq_label, tokens.muted_ink, tokens))
                    .child(render_badge("ROTATED".to_owned(), tokens.info, tokens))
                    .child(render_jump_chip(
                        SharedString::from(format!("timeline-rotated-{}", event.seq)),
                        SharedString::from(format!("→ {successor}")),
                        tokens,
                        cx.listener(move |_this, _event, _window, cx| {
                            cx.emit(TimelineViewEvent::JumpToThread(target.clone()));
                        }),
                    ))
                    .into_any_element()
            }
            TimelineEventBody::TokenUsageRecorded { tokens_used } => {
                render_audit_row(seq_label, format!("{} tok", format_u64_grouped(*tokens_used)), tokens)
                    .into_any_element()
            }
            TimelineEventBody::ActiveRunChanged { run_id } => {
                let label = run_id
                    .as_ref()
                    .map_or_else(|| "Run idle".to_owned(), |id| format!("Run {id} active"));
                render_audit_row(seq_label, label, tokens).into_any_element()
            }
            TimelineEventBody::BucketChanged { bucket } => {
                render_audit_row(seq_label, format!("Bucket → {bucket:?}"), tokens)
                    .into_any_element()
            }
            TimelineEventBody::PinnedChanged { pinned } => render_audit_row(
                seq_label,
                if *pinned { "Pinned" } else { "Unpinned" }.to_owned(),
                tokens,
            )
            .into_any_element(),
            TimelineEventBody::SnoozedChanged { snoozed } => render_audit_row(
                seq_label,
                if *snoozed { "Snoozed" } else { "Unsnoozed" }.to_owned(),
                tokens,
            )
            .into_any_element(),
            TimelineEventBody::Settled => {
                render_audit_row(seq_label, "Settled".to_owned(), tokens).into_any_element()
            }
            TimelineEventBody::DriverSwitched { driver } => render_audit_row(
                seq_label,
                format!("Driver → {}", driver_label(driver)),
                tokens,
            )
            .into_any_element(),
            TimelineEventBody::PullRequestLinked { pr_url } => {
                render_audit_row(seq_label, format!("PR linked → {pr_url}"), tokens)
                    .into_any_element()
            }
        }
    }

    fn render_gate_card(
        &self,
        seq: SeqCursor,
        gate_id: &str,
        question: &str,
        tokens: &TimelineChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let seq_label = format!("#{seq}");
        let resolution = self.controller().gate_resolution(gate_id);
        let mut card = div()
            .flex()
            .flex_col()
            .gap(px(8.0))
            .p(px(10.0))
            .rounded(tokens.corner_radius)
            .bg(tokens.surface_2)
            .border_1()
            .border_color(if resolution.is_some() {
                tokens.hairline
            } else {
                tokens.warning
            })
            .child(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(6.0))
                    .child(render_badge(seq_label, tokens.muted_ink, tokens))
                    .child(render_badge(format!("GATE {gate_id}"), tokens.warning, tokens)),
            )
            .child(
                div()
                    .font(tokens.prose_font.clone())
                    .text_size(tokens.body_font_px)
                    .text_color(tokens.ink)
                    .child(question.to_owned()),
            );

        if let Some(res) = resolution {
            let (label, color) = if res.approved {
                ("APPROVED", tokens.success)
            } else {
                ("DENIED", tokens.danger)
            };
            let mut status = div()
                .flex()
                .flex_row()
                .items_center()
                .gap(px(6.0))
                .child(render_badge(label.to_owned(), color, tokens));
            if let Some(ans) = &res.answer {
                status = status.child(
                    div()
                        .font(tokens.chrome_font.clone())
                        .text_size(tokens.meta_font_px)
                        .text_color(tokens.muted_ink)
                        .child(ans.clone()),
                );
            }
            card = card.child(status);
        } else {
            let approve_id = gate_id.to_owned();
            let deny_id = gate_id.to_owned();
            card = card.child(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(6.0))
                    .child(render_action_button(
                        SharedString::from(format!("timeline-gate-approve-{}-{gate_id}", seq.0)),
                        SharedString::from("Approve"),
                        true,
                        tokens,
                        cx.listener(move |_this, _event, _window, cx| {
                            cx.emit(TimelineViewEvent::ActionRequested(
                                UserThreadAction::ApproveGate {
                                    gate_id: approve_id.clone(),
                                    answer: None,
                                },
                            ));
                        }),
                    ))
                    .child(render_action_button(
                        SharedString::from(format!("timeline-gate-deny-{}-{gate_id}", seq.0)),
                        SharedString::from("Deny"),
                        false,
                        tokens,
                        cx.listener(move |_this, _event, _window, cx| {
                            cx.emit(TimelineViewEvent::ActionRequested(
                                UserThreadAction::DenyGate {
                                    gate_id: deny_id.clone(),
                                    answer: None,
                                },
                            ));
                        }),
                    )),
            );
        }
        card
    }

    fn render_worker_mail_card(
        &self,
        seq: SeqCursor,
        mail: &WorkerMail,
        tokens: &TimelineChromeTokens,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let seq_label = format!("#{seq}");
        let mut card = div()
            .flex()
            .flex_col()
            .gap(px(6.0))
            .p(px(10.0))
            .rounded(tokens.corner_radius)
            .bg(tokens.surface_2)
            .border_1()
            .border_color(tokens.hairline);

        let (child_ref, badge_label, badge_color, body_text, body_color, diff_stats) = match mail {
            WorkerMail::WorkerDone {
                child,
                diff_added,
                diff_removed,
                summary,
            } => (
                child,
                "WORKER DONE".to_owned(),
                tokens.success,
                summary,
                tokens.ink,
                Some((*diff_added, *diff_removed)),
            ),
            WorkerMail::WorkerFailed { child, reason } => (
                child,
                "WORKER FAILED".to_owned(),
                tokens.danger,
                reason,
                tokens.danger,
                None,
            ),
            WorkerMail::DecisionGateRequested {
                child,
                gate_id,
                question,
            } => (
                child,
                format!("CHILD GATE {gate_id}"),
                tokens.warning,
                question,
                tokens.ink,
                None,
            ),
        };

        let mut meta = div()
            .flex()
            .flex_row()
            .flex_wrap()
            .items_center()
            .gap(px(6.0))
            .child(render_badge(seq_label, tokens.muted_ink, tokens))
            .child(render_badge(badge_label, badge_color, tokens));

        if let Some((added, removed)) = diff_stats {
            meta = meta
                .child(
                    div()
                        .font(tokens.tabular_bold_font.clone())
                        .text_size(tokens.badge_font_px)
                        .text_color(tokens.success)
                        .child(format!("+{added}")),
                )
                .child(
                    div()
                        .font(tokens.tabular_bold_font.clone())
                        .text_size(tokens.badge_font_px)
                        .text_color(tokens.danger)
                        .child(format!("-{removed}")),
                );
        }

        let target = child_ref.clone();
        meta = meta.child(render_jump_chip(
            SharedString::from(format!("timeline-worker-jump-{seq}")),
            SharedString::from(format!("↗ {child_ref}")),
            tokens,
            cx.listener(move |_this, _event, _window, cx| {
                cx.emit(TimelineViewEvent::JumpToThread(target.clone()));
            }),
        ));

        card = card.child(meta).child(
            div()
                .font(tokens.prose_font.clone())
                .text_size(tokens.body_font_px)
                .text_color(body_color)
                .child(body_text.clone()),
        );
        card
    }

}

fn trigger_label(source: TriggerSource) -> &'static str {
    match source {
        TriggerSource::Operator => "OPERATOR",
        TriggerSource::EditorSessionBridge => "EDITOR",
        TriggerSource::GatewayChannel => "GATEWAY",
        TriggerSource::GroupRoom => "ROOM",
        TriggerSource::Handoff => "HANDOFF",
    }
}

pub(super) fn render_badge(label: String, fg: Rgba, tokens: &TimelineChromeTokens) -> impl IntoElement {
    div()
        .flex_shrink_0()
        .px(px(6.0))
        .py(px(2.0))
        .rounded(tokens.corner_radius)
        .bg(tokens.surface_2)
        .border_1()
        .border_color(tokens.hairline)
        .font(tokens.tabular_font.clone())
        .text_size(tokens.badge_font_px)
        .text_color(fg)
        .child(label)
}

pub(super) fn render_draft_field(
    id: SharedString,
    value: &str,
    placeholder: &str,
    focused: bool,
    tokens: &TimelineChromeTokens,
    on_click: impl Fn(&gpui::ClickEvent, &mut Window, &mut gpui::App) + 'static,
) -> impl IntoElement {
    div()
        .id(id)
        .cursor_text()
        .min_w(px(140.0))
        .max_w(px(240.0))
        .truncate()
        .px(px(8.0))
        .py(px(3.0))
        .rounded(tokens.corner_radius)
        .bg(tokens.canvas)
        .border_1()
        .border_color(if focused {
            tokens.focus_border
        } else {
            tokens.hairline
        })
        .font(tokens.chrome_font.clone())
        .text_size(tokens.badge_font_px)
        .text_color(if value.is_empty() {
            tokens.muted_ink
        } else {
            tokens.ink
        })
        .on_click(on_click)
        .child(if value.is_empty() {
            placeholder.to_owned()
        } else {
            value.to_owned()
        })
}

pub(super) fn render_audit_row(
    seq_label: String,
    text: String,
    tokens: &TimelineChromeTokens,
) -> impl IntoElement {
    div()
        .flex()
        .flex_row()
        .items_center()
        .gap(px(6.0))
        .font(tokens.tabular_font.clone())
        .text_size(tokens.meta_font_px)
        .text_color(tokens.muted_ink)
        .child(render_badge(seq_label, tokens.muted_ink, tokens))
        .child(text)
}

pub(super) fn render_action_button(
    id: SharedString,
    label: SharedString,
    active: bool,
    tokens: &TimelineChromeTokens,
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

pub(super) fn render_jump_chip(
    id: SharedString,
    label: SharedString,
    tokens: &TimelineChromeTokens,
    on_click: impl Fn(&gpui::ClickEvent, &mut Window, &mut gpui::App) + 'static,
) -> impl IntoElement {
    div()
        .id(id)
        .cursor_pointer()
        .flex_shrink_0()
        .px(px(6.0))
        .py(px(2.0))
        .rounded(tokens.corner_radius)
        .bg(tokens.surface_2)
        .border_1()
        .border_color(tokens.focus_border)
        .font(tokens.chrome_font.clone())
        .text_size(tokens.badge_font_px)
        .text_color(tokens.info)
        .on_click(on_click)
        .child(label)
}
