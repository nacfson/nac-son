use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use gpui::{
    AnyWindowHandle, App, AppContext, Bounds, ClipboardItem, Context, Entity, IntoElement,
    ParentElement, Render, Styled, Subscription, Task, TitlebarOptions, Window, WindowBounds,
    WindowHandle, WindowId, WindowOptions, div, px, size,
};
use nacson_proto::{DriverKind, GlobalThreadRef, ThreadSummary};
use tokio::runtime::Handle;

use crate::client::{ClientStreamEvent, LocalDaemonClient, WindowSubscription};
use crate::inspector::{
    HermesStatus, InspectorController, InspectorEvent, InspectorNotice, InspectorView,
    TerminalGridAdapter,
};
use crate::theme::OpenCodePlexTheme;
use crate::timeline::{TimelineController, TimelineView, TimelineViewEvent, UiNotice, UserThreadAction};

use super::WORKSPACE_BAR_FONT_PX;
use super::actions::{
    RequestGeneration, apply_action_outcome, apply_hunk_stage_failure, dispatch_expand_patch,
    dispatch_refresh_diff, dispatch_stage_hunk, dispatch_timeline_action, render_bar_button,
    render_notice_strip, spawn_on_tokio,
};

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct PopoutWindowId(u64);

enum PopoutEntryKind {
    HeadlessTest {
        subscription: WindowSubscription,
    },
    LiveWindow {
        window_id: Option<WindowId>,
        window_handle: Option<AnyWindowHandle>,
    },
}

struct PopoutEntry {
    thread_ref: GlobalThreadRef,
    kind: PopoutEntryKind,
}

impl PopoutEntry {
    fn window_id(&self) -> Option<WindowId> {
        match &self.kind {
            PopoutEntryKind::LiveWindow { window_id, .. } => *window_id,
            PopoutEntryKind::HeadlessTest { .. } => None,
        }
    }

    fn has_pending_window(&self) -> bool {
        matches!(
            self.kind,
            PopoutEntryKind::LiveWindow {
                window_id: None,
                ..
            }
        )
    }
}

pub struct PopoutLaunchParams {
    pub client: Arc<LocalDaemonClient>,
    pub subscription: WindowSubscription,
    pub thread_ref: GlobalThreadRef,
    pub theme: OpenCodePlexTheme,
    pub driver: DriverKind,
    pub catalog: Vec<ThreadSummary>,
    pub rt_handle: Option<Handle>,
}

pub struct PopoutWindowRegistry {
    client: Arc<LocalDaemonClient>,
    next_id: u64,
    entries: HashMap<PopoutWindowId, PopoutEntry>,
    closed_window_ids: HashSet<WindowId>,
}

impl PopoutWindowRegistry {
    pub fn new(client: Arc<LocalDaemonClient>) -> Self {
        Self {
            client,
            next_id: 0,
            entries: HashMap::new(),
            closed_window_ids: HashSet::new(),
        }
    }

    pub fn client(&self) -> &Arc<LocalDaemonClient> {
        &self.client
    }

    fn alloc_id(&mut self) -> PopoutWindowId {
        self.next_id = self.next_id.wrapping_add(1);
        PopoutWindowId(self.next_id)
    }

    fn prune_closed_window_ids(&mut self) {
        if !self.entries.values().any(PopoutEntry::has_pending_window) {
            self.closed_window_ids.clear();
        }
    }

    pub fn register_pending_popout(&mut self, thread_ref: GlobalThreadRef) -> PopoutWindowId {
        let id = self.alloc_id();
        self.entries.insert(
            id,
            PopoutEntry {
                thread_ref,
                kind: PopoutEntryKind::LiveWindow {
                    window_id: None,
                    window_handle: None,
                },
            },
        );
        id
    }

    pub fn register_test_popout(&mut self, thread_ref: GlobalThreadRef) -> PopoutWindowId {
        let id = self.alloc_id();
        let subscription = self.client.subscribe_window();
        self.entries.insert(
            id,
            PopoutEntry {
                thread_ref,
                kind: PopoutEntryKind::HeadlessTest { subscription },
            },
        );
        id
    }

    pub fn close_popout(&mut self, win_id: PopoutWindowId) -> bool {
        let removed = self.entries.remove(&win_id).is_some();
        self.prune_closed_window_ids();
        removed
    }

    pub fn fail_open_popout(&mut self, win_id: PopoutWindowId) -> bool {
        self.close_popout(win_id)
    }

    pub fn open_thread_window(
        &mut self,
        thread_ref: GlobalThreadRef,
        theme: OpenCodePlexTheme,
        driver: DriverKind,
        catalog: Vec<ThreadSummary>,
        rt_handle: Option<Handle>,
        cx: &mut App,
    ) -> (PopoutWindowId, Task<gpui::Result<WindowHandle<PopoutThreadView>>>) {
        let win_id = self.register_pending_popout(thread_ref.clone());

        let bounds = Bounds::centered(None, size(px(1160.0), px(820.0)), cx);
        let title = format!("nac-son — {thread_ref}");
        let options = WindowOptions {
            window_bounds: Some(WindowBounds::Windowed(bounds)),
            titlebar: Some(TitlebarOptions {
                title: Some(title.into()),
                appears_transparent: false,
                traffic_light_position: None,
            }),
            ..Default::default()
        };

        let client = Arc::clone(&self.client);
        let task = cx.open_window(options, move |_window, cx| {
            let subscription = client.subscribe_window();
            cx.new(|cx| {
                PopoutThreadView::new(
                    PopoutLaunchParams {
                        client,
                        subscription,
                        thread_ref,
                        theme,
                        driver,
                        catalog,
                        rt_handle,
                    },
                    cx,
                )
            })
        });

        (win_id, task)
    }

    pub fn attach_window_id(
        &mut self,
        win_id: PopoutWindowId,
        window_id: WindowId,
        window_is_open: bool,
    ) -> bool {
        let closed_early = self.closed_window_ids.remove(&window_id) || !window_is_open;
        if closed_early {
            self.entries.remove(&win_id);
            self.prune_closed_window_ids();
            return false;
        }
        let Some(entry) = self.entries.get_mut(&win_id) else {
            self.prune_closed_window_ids();
            return false;
        };
        if let PopoutEntryKind::LiveWindow { window_id: slot, .. } = &mut entry.kind {
            *slot = Some(window_id);
        }
        self.prune_closed_window_ids();
        true
    }

    pub fn attach_window_handle(
        &mut self,
        win_id: PopoutWindowId,
        handle: AnyWindowHandle,
        window_is_open: bool,
    ) -> bool {
        if !self.attach_window_id(win_id, handle.window_id(), window_is_open) {
            return false;
        }
        if let Some(entry) = self.entries.get_mut(&win_id)
            && let PopoutEntryKind::LiveWindow { window_handle, .. } = &mut entry.kind
        {
            *window_handle = Some(handle);
            return true;
        }
        false
    }

    pub fn close_thread_window(&mut self, win_id: PopoutWindowId, cx: &mut App) -> bool {
        let Some(entry) = self.entries.remove(&win_id) else {
            self.prune_closed_window_ids();
            return false;
        };
        self.prune_closed_window_ids();
        if let PopoutEntryKind::LiveWindow {
            window_handle: Some(handle),
            ..
        } = entry.kind
        {
            let _ = handle.update(cx, |_, window, _| window.remove_window());
        }
        true
    }

    pub fn close_by_window_id(&mut self, window_id: WindowId) -> Option<PopoutWindowId> {
        let matched = self
            .entries
            .iter()
            .find(|(_, entry)| entry.window_id() == Some(window_id))
            .map(|(id, _)| *id);
        if let Some(id) = matched {
            self.entries.remove(&id);
            self.prune_closed_window_ids();
            return Some(id);
        }
        if self.entries.values().any(PopoutEntry::has_pending_window) {
            self.closed_window_ids.insert(window_id);
        }
        None
    }

    pub fn active_popout_count(&self) -> usize {
        self.entries.len()
    }

    pub fn popout_threads(&self) -> Vec<(PopoutWindowId, GlobalThreadRef)> {
        let mut items: Vec<(PopoutWindowId, GlobalThreadRef)> = self
            .entries
            .iter()
            .map(|(id, entry)| (*id, entry.thread_ref.clone()))
            .collect();
        items.sort_by_key(|(id, _)| id.0);
        items
    }

    pub fn subscription_mut(&mut self, win_id: PopoutWindowId) -> Option<&mut WindowSubscription> {
        match &mut self.entries.get_mut(&win_id)?.kind {
            PopoutEntryKind::HeadlessTest { subscription } => Some(subscription),
            PopoutEntryKind::LiveWindow { .. } => None,
        }
    }
}

pub struct PopoutThreadView {
    client: Arc<LocalDaemonClient>,
    rt_handle: Option<Handle>,
    thread_ref: GlobalThreadRef,
    theme: OpenCodePlexTheme,
    timeline: Entity<TimelineView>,
    inspector: Entity<InspectorView>,
    thread_request_gen: RequestGeneration,
    diff_request_gen: RequestGeneration,
    notice: Option<UiNotice>,
    _subscriptions: Vec<Subscription>,
    _stream_task: Task<()>,
}

impl PopoutThreadView {
    pub fn new(params: PopoutLaunchParams, cx: &mut Context<Self>) -> Self {
        let PopoutLaunchParams {
            client,
            mut subscription,
            thread_ref,
            theme,
            driver,
            catalog,
            rt_handle,
        } = params;
        let timeline_ctrl = TimelineController::new(Arc::clone(&client), thread_ref.clone(), driver);
        let timeline = cx.new(|cx| {
            TimelineView::new(theme, timeline_ctrl)
                .with_catalog(catalog)
                .with_focus_handle(cx.focus_handle())
        });

        let inspector_ctrl = InspectorController::new(Arc::clone(&client), thread_ref.clone());
        let mut hermes = HermesStatus::local_default();
        hermes.environment_id = thread_ref.environment_id.clone();
        hermes.online = subscription.is_connected();
        let inspector = cx.new(|_| {
            InspectorView::new(theme, inspector_ctrl, TerminalGridAdapter::new(80, 24), hermes)
        });

        let timeline_sub = cx.subscribe(&timeline, Self::on_timeline_event);
        let inspector_sub = cx.subscribe(&inspector, Self::on_inspector_event);

        let stream_task = cx.spawn(async move |this, cx| {
            while let Some(stream_event) = subscription.recv_event().await {
                let updated = this.update(cx, |view, cx| match stream_event {
                    ClientStreamEvent::Delta(delta) => {
                        view.timeline.update(cx, |tl, cx| {
                            tl.controller_mut().apply_event(*delta);
                            cx.notify();
                        });
                    }
                    ClientStreamEvent::ResyncRequired => {
                        view.inspector.update(cx, |insp, cx| {
                            let mut hermes = insp.hermes().clone();
                            hermes.online = true;
                            insp.set_hermes(hermes);
                            cx.notify();
                        });
                        view.reload_thread(cx);
                    }
                });
                if updated.is_err() {
                    break;
                }
            }
        });

        let mut view = Self {
            client,
            rt_handle,
            thread_ref,
            theme,
            timeline,
            inspector,
            thread_request_gen: RequestGeneration::new(),
            diff_request_gen: RequestGeneration::new(),
            notice: None,
            _subscriptions: vec![timeline_sub, inspector_sub],
            _stream_task: stream_task,
        };
        view.reload_thread(cx);
        view
    }

    fn reload_thread(&mut self, cx: &mut Context<Self>) {
        let Some(rt) = self.rt_handle.as_ref() else {
            return;
        };
        let generation = self.thread_request_gen.advance();
        let client = Arc::clone(&self.client);
        let thread_ref = self.thread_ref.clone();
        let rx = spawn_on_tokio(rt, async move {
            let page = client.fetch_thread_page(&thread_ref).await;
            (thread_ref, page)
        });
        cx.spawn(async move |this, cx| {
            let Ok((thread_ref, result)) = rx.await else {
                return;
            };
            let _ = this.update(cx, |view, cx| {
                if view.thread_ref != thread_ref || !view.thread_request_gen.is_current(generation)
                {
                    return;
                }
                match result {
                    Ok(page) => {
                        view.timeline.update(cx, |tl, cx| {
                            tl.controller_mut().apply_page(&page);
                            cx.notify();
                        });
                    }
                    Err(err) => {
                        view.notice = Some(UiNotice::error(err.to_string()));
                    }
                }
                cx.notify();
            });
        })
        .detach();
        self.refresh_diffs(cx);
    }

    fn refresh_diffs(&mut self, cx: &mut Context<Self>) {
        let Some(rt) = self.rt_handle.as_ref() else {
            return;
        };
        let generation = self.diff_request_gen.advance();
        let rx = dispatch_refresh_diff(rt, Arc::clone(&self.client), self.thread_ref.clone());
        cx.spawn(async move |this, cx| {
            let Ok((thread_ref, outcome)) = rx.await else {
                return;
            };
            let _ = this.update(cx, |view, cx| {
                if view.thread_ref != thread_ref || !view.diff_request_gen.is_current(generation) {
                    return;
                }
                match outcome {
                    Ok(files) => {
                        view.inspector.update(cx, |insp, cx| {
                            insp.controller_mut().apply_diff_snapshot(files);
                            cx.notify();
                        });
                    }
                    Err(notice) => {
                        view.notice = Some(UiNotice::error(notice.message));
                    }
                }
                cx.notify();
            });
        })
        .detach();
    }

    fn on_timeline_event(
        &mut self,
        _emitter: Entity<TimelineView>,
        event: &TimelineViewEvent,
        cx: &mut Context<Self>,
    ) {
        let action = match event {
            TimelineViewEvent::ActionRequested(action) => action,
            TimelineViewEvent::JumpToThread(target) => {
                self.notice = Some(UiNotice::info(format!(
                    "Thread jump target {target} is available in the primary window."
                )));
                cx.notify();
                return;
            }
            TimelineViewEvent::CopyReferenceRequested(value) => {
                cx.write_to_clipboard(ClipboardItem::new_string(value.clone()));
                self.notice = Some(UiNotice::info(format!("Copied reference: {value}")));
                cx.notify();
                return;
            }
            TimelineViewEvent::MentionSelected(_) | TimelineViewEvent::NoticeDismissed => return,
        };
        if let UserThreadAction::JumpToThread(target) = action {
            self.notice = Some(UiNotice::info(format!(
                "Thread jump target {target} is available in the primary window."
            )));
            cx.notify();
            return;
        }
        let Some(rt) = self.rt_handle.as_ref() else {
            return;
        };
        let rx = self.timeline.read_with(cx, |tl, _| {
            dispatch_timeline_action(rt, Arc::clone(&self.client), tl, action.clone())
        });
        cx.spawn(async move |this, cx| {
            let Ok(outcome) = rx.await else {
                return;
            };
            let _ = this.update(cx, |view, cx| {
                let notice = view
                    .timeline
                    .update(cx, |tl, cx| {
                        let note = apply_action_outcome(tl, None, outcome);
                        cx.notify();
                        note
                    });
                if let Some(note) = notice {
                    view.notice = Some(note);
                }
                cx.notify();
            });
        })
        .detach();
    }

    fn on_inspector_event(
        &mut self,
        _emitter: Entity<InspectorView>,
        event: &InspectorEvent,
        cx: &mut Context<Self>,
    ) {
        match event {
            InspectorEvent::RefreshDiffRequested => self.refresh_diffs(cx),
            InspectorEvent::ExpandFilePatchRequested(rel_path) => {
                let Some(rt) = self.rt_handle.as_ref() else {
                    return;
                };
                let rx = dispatch_expand_patch(
                    rt,
                    Arc::clone(&self.client),
                    self.thread_ref.clone(),
                    rel_path.clone(),
                );
                cx.spawn(async move |this, cx| {
                    let Ok((thread_ref, path, outcome)) = rx.await else {
                        return;
                    };
                    let _ = this.update(cx, |view, cx| {
                        if view.thread_ref != thread_ref {
                            return;
                        }
                        match outcome {
                            Ok(patch) => {
                                let apply_err = view.inspector.update(cx, |insp, cx| {
                                    let res = insp
                                        .controller_mut()
                                        .apply_expanded_file_patch(&path, patch);
                                    cx.notify();
                                    res.err()
                                });
                                if let Some(err) = apply_err
                                    && !matches!(err, nacson_proto::RpcError::NotFound(_))
                                {
                                    view.notice = Some(UiNotice::from_rpc_error(err));
                                }
                            }
                            Err(notice) => {
                                view.notice = Some(UiNotice::error(notice.message));
                            }
                        }
                        cx.notify();
                    });
                })
                .detach();
            }
            InspectorEvent::HunkStageToggled {
                path,
                hunk_header,
                staged,
            } => {
                let Some(rt) = self.rt_handle.as_ref() else {
                    self.notice = Some(apply_hunk_stage_failure(
                        &self.inspector,
                        path,
                        hunk_header,
                        *staged,
                        true,
                        InspectorNotice::error("Cannot stage hunk: daemon runtime is unavailable."),
                        cx,
                    ));
                    cx.notify();
                    return;
                };
                let Some(hunk_patch) = self
                    .inspector
                    .read_with(cx, |insp, _| insp.controller().hunk_patch(path, hunk_header))
                else {
                    self.notice = Some(apply_hunk_stage_failure(
                        &self.inspector,
                        path,
                        hunk_header,
                        *staged,
                        true,
                        InspectorNotice::error(format!(
                            "Cannot stage hunk: patch not loaded for {path} ({hunk_header})."
                        )),
                        cx,
                    ));
                    cx.notify();
                    return;
                };
                let expected_diff_gen = self.diff_request_gen.current();
                let expected_ref = self.thread_ref.clone();
                let expected_path = path.clone();
                let expected_header = hunk_header.clone();
                let expected_staged = *staged;
                let rx = dispatch_stage_hunk(
                    rt,
                    Arc::clone(&self.client),
                    expected_ref.clone(),
                    expected_path.clone(),
                    expected_header.clone(),
                    hunk_patch,
                    expected_staged,
                );
                cx.spawn(async move |this, cx| {
                    let result = rx.await;
                    let _ = this.update(cx, |view, cx| {
                        let Ok((thread_ref, path, hunk_header, staged, outcome)) = result else {
                            if view.thread_ref != expected_ref {
                                return;
                            }
                            let revert = view.diff_request_gen.is_current(expected_diff_gen);
                            view.notice = Some(apply_hunk_stage_failure(
                                &view.inspector,
                                &expected_path,
                                &expected_header,
                                expected_staged,
                                revert,
                                InspectorNotice::error("Hunk staging request failed unexpectedly."),
                                cx,
                            ));
                            cx.notify();
                            return;
                        };
                        if view.thread_ref != thread_ref {
                            return;
                        }
                        match outcome {
                            Ok(()) => {
                                view.inspector.update(cx, |insp, cx| {
                                    insp.controller_mut().clear_notice();
                                    cx.notify();
                                });
                            }
                            Err(notice) => {
                                let revert = view.diff_request_gen.is_current(expected_diff_gen);
                                view.notice = Some(apply_hunk_stage_failure(
                                    &view.inspector,
                                    &path,
                                    &hunk_header,
                                    staged,
                                    revert,
                                    notice,
                                    cx,
                                ));
                            }
                        }
                        cx.notify();
                    });
                })
                .detach();
            }
            _ => {}
        }
    }

    fn apply_theme(&mut self, theme: OpenCodePlexTheme, cx: &mut Context<Self>) {
        self.theme = theme;
        self.timeline.update(cx, |tl, cx| {
            tl.set_theme(theme);
            cx.notify();
        });
        self.inspector.update(cx, |insp, cx| {
            insp.set_theme(theme);
            cx.notify();
        });
        cx.notify();
    }
}

impl Render for PopoutThreadView {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = self.theme;
        let polarity_label = match theme.polarity {
            crate::theme::ThemePolarity::Paper => "Paper",
            crate::theme::ThemePolarity::Charcoal => "Charcoal",
        };
        let font_label = match theme.font_mode {
            crate::theme::FontMode::PlexSeries => "Plex",
            crate::theme::FontMode::PurePlexMono => "Mono",
        };

        let header = div()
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
                            .px(px(6.0))
                            .py(px(1.0))
                            .rounded(theme.corner_radius())
                            .bg(theme.surface_2_color())
                            .border_1()
                            .border_color(theme.hairline_color())
                            .font(theme.chrome_font().to_gpui_font(gpui::FontWeight::SEMIBOLD))
                            .text_size(OpenCodePlexTheme::clamped_font_pixels(WORKSPACE_BAR_FONT_PX))
                            .text_color(theme.muted_ink_color())
                            .child("POP-OUT"),
                    )
                    .child(
                        div()
                            .truncate()
                            .font(theme.chrome_font().to_gpui_font(gpui::FontWeight::SEMIBOLD))
                            .text_size(OpenCodePlexTheme::clamped_font_pixels(WORKSPACE_BAR_FONT_PX))
                            .text_color(theme.ink_color())
                            .child(self.thread_ref.to_string()),
                    ),
            )
            .child(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(4.0))
                    .child(render_bar_button(
                        "popout-toggle-polarity",
                        polarity_label,
                        false,
                        theme,
                        cx.listener(|this, _event, _window, cx| {
                            let next = OpenCodePlexTheme::new(
                                this.theme.polarity.toggle(),
                                this.theme.font_mode,
                            );
                            this.apply_theme(next, cx);
                        }),
                    ))
                    .child(render_bar_button(
                        "popout-toggle-font",
                        font_label,
                        false,
                        theme,
                        cx.listener(|this, _event, _window, cx| {
                            let next = OpenCodePlexTheme::new(
                                this.theme.polarity,
                                this.theme.font_mode.toggle(),
                            );
                            this.apply_theme(next, cx);
                        }),
                    ))
                    .child(render_bar_button(
                        "popout-close-btn",
                        "Close",
                        false,
                        theme,
                        cx.listener(|_this, _event, window, _cx| {
                            window.remove_window();
                        }),
                    )),
            );

        let mut root = div()
            .flex()
            .flex_col()
            .size_full()
            .bg(theme.canvas_color())
            .text_color(theme.ink_color())
            .child(header);

        if let Some(notice) = &self.notice {
            root = root.child(render_notice_strip(
                "popout-notice-dismiss",
                notice,
                theme,
                cx.listener(|this, _event, _window, cx| {
                    this.notice = None;
                    cx.notify();
                }),
            ));
        }

        root.child(
            div()
                .flex()
                .flex_row()
                .flex_1()
                .min_h_0()
                .min_w_0()
                .child(div().flex_1().min_w_0().h_full().child(self.timeline.clone()))
                .child(
                    div()
                        .w(px(460.0))
                        .flex_shrink_0()
                        .h_full()
                        .child(self.inspector.clone()),
                ),
        )
    }
}
