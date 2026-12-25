use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use gpui::{
    App, Entity, InteractiveElement, IntoElement, ParentElement, SharedString,
    StatefulInteractiveElement, Styled, Window, div, px,
};
use nacson_proto::{
    DiffFileEntry, EnvironmentId, GlobalThreadRef, ProjectId, RpcCommand, RpcError, RpcResponse,
    ThreadId, ThreadKind, TimelineEventBody, TimelinePage,
};
use tokio::runtime::Handle;
use tokio::sync::oneshot;

use crate::client::LocalDaemonClient;
use crate::inspector::{InspectorController, InspectorNotice, InspectorView};
use crate::theme::OpenCodePlexTheme;
use crate::timeline::{
    NoticeSeverity, TimelineController, TimelineDraftState, TimelineView, UiNotice,
    UserThreadAction,
};

use super::WORKSPACE_BAR_FONT_PX;
use super::default_driver;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RequestGeneration {
    current: u64,
}

impl RequestGeneration {
    pub const fn new() -> Self {
        Self { current: 0 }
    }

    pub fn advance(&mut self) -> u64 {
        self.current = self.current.wrapping_add(1);
        self.current
    }

    pub fn current(&self) -> u64 {
        self.current
    }

    pub fn is_current(&self, generation: u64) -> bool {
        self.current == generation
    }
}

pub fn delta_affects_catalog_summary(body: &TimelineEventBody) -> bool {
    match body {
        TimelineEventBody::AssistantDelta { .. }
        | TimelineEventBody::TokenUsageRecorded { .. }
        | TimelineEventBody::DriverSwitched { .. }
        | TimelineEventBody::PullRequestLinked { .. } => false,
        TimelineEventBody::ThreadCreated { .. }
        | TimelineEventBody::PromptAppended { .. }
        | TimelineEventBody::ActiveRunChanged { .. }
        | TimelineEventBody::GateRequested { .. }
        | TimelineEventBody::GateResolved { .. }
        | TimelineEventBody::WorkerMailReceived { .. }
        | TimelineEventBody::ThreadRotated { .. }
        | TimelineEventBody::BucketChanged { .. }
        | TimelineEventBody::PinnedChanged { .. }
        | TimelineEventBody::SnoozedChanged { .. }
        | TimelineEventBody::Settled => true,
    }
}

pub(super) struct ActionOutcome {
    pub thread_ref: GlobalThreadRef,
    pub succeeded: bool,
    pub clear_composer: bool,
    pub clear_commit: bool,
    pub clear_pr_title: bool,
    pub pr_url: Option<String>,
    pub notice: Option<UiNotice>,
}

pub(super) fn spawn_on_tokio<F, T>(rt: &Handle, future: F) -> oneshot::Receiver<T>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let (tx, rx) = oneshot::channel();
    rt.spawn(async move {
        let _ = tx.send(future.await);
    });
    rx
}

pub(super) fn dispatch_timeline_action(
    rt: &Handle,
    client: Arc<LocalDaemonClient>,
    timeline: &TimelineView,
    action: UserThreadAction,
) -> oneshot::Receiver<ActionOutcome> {
    let ctrl = timeline.controller();
    let thread_ref = ctrl.thread_ref().clone();
    let driver = ctrl.current_driver().clone();
    let title = ctrl.title().to_owned();
    let kind = ctrl.thread_kind().cloned();
    let events = ctrl.events().to_vec();
    let active_pr = ctrl.active_pr_url().map(str::to_owned);

    let is_prompt = matches!(action, UserThreadAction::SendPrompt { .. });
    let is_commit = matches!(action, UserThreadAction::Commit { .. });
    let is_open_pr = matches!(action, UserThreadAction::OpenPr { .. });

    spawn_on_tokio(rt, async move {
        let mut worker = TimelineController::new(client, thread_ref.clone(), driver);
        worker.set_title(title);
        if let Some(thread_kind) = kind {
            worker.set_thread_kind(thread_kind);
        }
        worker.set_active_pr_url(active_pr);
        if !events.is_empty() {
            let page = TimelinePage {
                thread_ref: thread_ref.clone(),
                events,
                next_before_seq: None,
                history_etag: nacson_proto::Etag::from_hash_hex("snapshot"),
            };
            worker.apply_page(&page);
        }

        let res = worker.submit_action(action).await;
        let ok = res.is_ok();
        let notice = match res {
            Ok(()) => worker.active_notice().cloned(),
            Err(err) => Some(err),
        };
        ActionOutcome {
            thread_ref,
            succeeded: ok,
            clear_composer: ok && is_prompt,
            clear_commit: ok && is_commit,
            clear_pr_title: ok && is_open_pr,
            pr_url: worker.active_pr_url().map(str::to_owned),
            notice,
        }
    })
}

pub(super) type DiffPatchOutcome = (GlobalThreadRef, Result<Vec<DiffFileEntry>, InspectorNotice>);
pub(super) type ExpandPatchOutcome = (GlobalThreadRef, String, Result<String, InspectorNotice>);
pub(super) type StageHunkOutcome = (
    GlobalThreadRef,
    String,
    String,
    bool,
    Result<(), InspectorNotice>,
);

pub(super) fn dispatch_stage_hunk(
    rt: &Handle,
    client: Arc<LocalDaemonClient>,
    thread_ref: GlobalThreadRef,
    rel_path: String,
    hunk_header: String,
    hunk_patch: String,
    staged: bool,
) -> oneshot::Receiver<StageHunkOutcome> {
    spawn_on_tokio(rt, async move {
        let env = thread_ref.environment_id.clone();
        let cmd = RpcCommand::StageDiffHunk {
            thread_ref: thread_ref.clone(),
            rel_path: rel_path.clone(),
            hunk_patch,
            staged,
        };
        let outcome = match client.send_command(&env, cmd).await {
            Ok(RpcResponse::Ack { .. }) => Ok(()),
            Ok(other) => Err(InspectorNotice::from_rpc_error(RpcError::Internal(format!(
                "expected Ack, got {other:?}"
            )))),
            Err(err) => Err(InspectorNotice::from_rpc_error(err)),
        };
        (thread_ref, rel_path, hunk_header, staged, outcome)
    })
}

pub(super) fn apply_hunk_stage_failure(
    inspector: &Entity<InspectorView>,
    path: &str,
    hunk_header: &str,
    staged: bool,
    revert_toggle: bool,
    notice: InspectorNotice,
    cx: &mut App,
) -> UiNotice {
    let ui_notice = UiNotice::error(notice.message.clone());
    inspector.update(cx, |insp, cx| {
        if revert_toggle {
            insp.controller_mut()
                .set_hunk_staged(path, hunk_header, !staged);
        }
        insp.controller_mut().set_notice(Some(notice));
        cx.notify();
    });
    ui_notice
}

pub(super) fn resolve_default_worktree_target(slug: &str) -> (ProjectId, std::path::PathBuf) {
    if let Ok(cwd) = std::env::current_dir()
        && cwd.is_dir()
    {
        let name = cwd
            .file_name()
            .and_then(|n| n.to_str())
            .filter(|n| !n.trim().is_empty())
            .unwrap_or("nac-son");
        return (ProjectId::from(name), cwd);
    }
    (
        ProjectId::from("nac-son"),
        std::path::PathBuf::from(format!("/tmp/nacson-{slug}")),
    )
}

pub(super) fn dispatch_create_worktree(
    rt: &Handle,
    client: Arc<LocalDaemonClient>,
    thread_id: ThreadId,
    branch: String,
    project_id: ProjectId,
    worktree_path: std::path::PathBuf,
) -> oneshot::Receiver<Result<GlobalThreadRef, UiNotice>> {
    spawn_on_tokio(rt, async move {
        let local = EnvironmentId::local();
        let cmd = RpcCommand::CreateThread {
            thread_id: thread_id.clone(),
            title: branch.clone(),
            kind: ThreadKind::WorktreeAgent {
                project_id,
                branch,
                worktree_path,
                driver: default_driver(),
            },
            provenance: None,
            pinned: false,
        };
        match client.send_command(&local, cmd).await {
            Ok(RpcResponse::Ack { .. }) => Ok(GlobalThreadRef::new(local, thread_id)),
            Ok(other) => Err(UiNotice::error(format!(
                "Unexpected CreateThread response: {other:?}"
            ))),
            Err(err) => Err(UiNotice::from_rpc_error(err)),
        }
    })
}

pub(super) fn dispatch_refresh_diff(
    rt: &Handle,
    client: Arc<LocalDaemonClient>,
    thread_ref: GlobalThreadRef,
) -> oneshot::Receiver<DiffPatchOutcome> {
    spawn_on_tokio(rt, async move {
        let mut worker = InspectorController::new(client, thread_ref.clone());
        let outcome = match worker.refresh_diff_snapshot().await {
            Ok(_) => Ok(worker
                .files()
                .iter()
                .map(|file| file.entry.clone())
                .collect()),
            Err(err) => Err(InspectorNotice::from_rpc_error(err)),
        };
        (thread_ref, outcome)
    })
}

pub(super) fn dispatch_expand_patch(
    rt: &Handle,
    client: Arc<LocalDaemonClient>,
    thread_ref: GlobalThreadRef,
    rel_path: String,
) -> oneshot::Receiver<ExpandPatchOutcome> {
    spawn_on_tokio(rt, async move {
        let env = thread_ref.environment_id.clone();
        let cmd = RpcCommand::ExpandFilePatch {
            thread_ref: thread_ref.clone(),
            rel_path: rel_path.clone(),
        };
        let outcome = match client.send_command(&env, cmd).await {
            Ok(RpcResponse::FilePatch {
                rel_path: returned_path,
                patch,
            }) if returned_path == rel_path => Ok(patch),
            Ok(RpcResponse::FilePatch {
                rel_path: returned_path,
                ..
            }) => Err(InspectorNotice::from_rpc_error(RpcError::InvalidRequest(
                format!(
                    "expanded patch path mismatch: expected '{rel_path}', got '{returned_path}'"
                ),
            ))),
            Ok(other) => Err(InspectorNotice::from_rpc_error(RpcError::Internal(format!(
                "expected FilePatch, got {other:?}"
            )))),
            Err(err) => Err(InspectorNotice::from_rpc_error(err)),
        };
        (thread_ref, rel_path, outcome)
    })
}

pub(super) fn apply_action_outcome(
    timeline: &mut TimelineView,
    drafts: Option<&mut HashMap<GlobalThreadRef, TimelineDraftState>>,
    outcome: ActionOutcome,
) -> Option<UiNotice> {
    if timeline.controller().thread_ref() != &outcome.thread_ref {
        if let Some(url) = outcome.pr_url {
            timeline.set_thread_pr_url(outcome.thread_ref.clone(), Some(url));
        }
        if let Some(drafts) = drafts
            && let Some(draft) = drafts.get_mut(&outcome.thread_ref)
        {
            if outcome.clear_composer {
                draft.composer_text.clear();
                draft.attached_mentions.clear();
                draft.selected_mention_idx = 0;
                draft.mention_popup_dismissed = false;
            }
            if outcome.clear_commit {
                draft.commit_draft.clear();
            }
            if outcome.clear_pr_title {
                draft.pr_title_draft.clear();
            }
            if *draft == TimelineDraftState::default() {
                drafts.remove(&outcome.thread_ref);
            }
        }
        return None;
    }
    if outcome.clear_composer {
        timeline.clear_composer_submission();
    }
    if outcome.clear_commit {
        timeline.set_commit_draft(String::new());
    }
    if outcome.clear_pr_title {
        timeline.set_pr_title_draft(String::new());
    }
    if let Some(url) = outcome.pr_url {
        timeline.controller_mut().set_active_pr_url(Some(url.clone()));
        timeline.set_thread_pr_url(outcome.thread_ref, Some(url));
    }
    outcome.notice
}

pub(super) fn render_bar_button(
    id: impl Into<SharedString>,
    label: impl Into<SharedString>,
    active: bool,
    theme: OpenCodePlexTheme,
    on_click: impl Fn(&gpui::ClickEvent, &mut Window, &mut App) + 'static,
) -> impl IntoElement {
    let (bg, fg, border) = if active {
        (theme.primary_color(), theme.canvas_color(), theme.primary_color())
    } else {
        (theme.surface_2_color(), theme.ink_color(), theme.hairline_color())
    };
    div()
        .id(id.into())
        .cursor_pointer()
        .flex_shrink_0()
        .px(px(8.0))
        .py(px(3.0))
        .rounded(theme.corner_radius())
        .bg(bg)
        .border_1()
        .border_color(border)
        .font(theme.chrome_font().to_gpui_font(gpui::FontWeight::SEMIBOLD))
        .text_size(OpenCodePlexTheme::clamped_font_pixels(WORKSPACE_BAR_FONT_PX))
        .text_color(fg)
        .on_click(on_click)
        .child(label.into())
}

pub(super) fn render_notice_strip(
    id: impl Into<SharedString>,
    notice: &UiNotice,
    theme: OpenCodePlexTheme,
    on_dismiss: impl Fn(&gpui::ClickEvent, &mut Window, &mut App) + 'static,
) -> impl IntoElement {
    let accent = match notice.severity {
        NoticeSeverity::Error => theme.danger_color(),
        NoticeSeverity::Warning => theme.warning_color(),
        NoticeSeverity::Info => theme.info_color(),
    };
    div()
        .flex()
        .flex_row()
        .items_center()
        .justify_between()
        .gap(px(8.0))
        .px(px(12.0))
        .py(px(6.0))
        .bg(theme.surface_2_color())
        .border_b(OpenCodePlexTheme::hairline_width())
        .border_color(accent)
        .child(
            div()
                .min_w_0()
                .truncate()
                .font(theme.chrome_font().to_gpui_font(gpui::FontWeight::SEMIBOLD))
                .text_size(OpenCodePlexTheme::clamped_font_pixels(WORKSPACE_BAR_FONT_PX))
                .text_color(accent)
                .child(notice.message.clone()),
        )
        .child(render_bar_button(id, "Dismiss", false, theme, on_dismiss))
}
