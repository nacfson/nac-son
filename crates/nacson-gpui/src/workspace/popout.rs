use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use gpui::{
    AnyWindowHandle, App, AppContext, Bounds, Context, Entity, IntoElement, ParentElement, Render,
    Styled, Subscription, Task, TitlebarOptions, Window, WindowBounds, WindowHandle, WindowId,
    WindowOptions, div, px, size,
};
use nacson_proto::{DriverKind, GlobalThreadRef, ThreadSummary};
use tokio::runtime::Handle;

use crate::client::{ClientStreamEvent, LocalDaemonClient, WindowSubscription};
use crate::inspector::{HermesStatus, InspectorController, InspectorEvent, InspectorView, TerminalGridAdapter};
use crate::theme::OpenCodePlexTheme;
use crate::timeline::{TimelineController, TimelineView, TimelineViewEvent, UiNotice, UserThreadAction};

use super::WORKSPACE_BAR_FONT_PX;
use super::actions::{
    RequestGeneration, apply_action_outcome, dispatch_expand_patch, dispatch_refresh_diff,
    dispatch_timeline_action, render_bar_button, render_notice_strip, spawn_on_tokio,
};

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct PopoutWindowId(u64);

struct PopoutEntry {
    thread_ref: GlobalThreadRef,
    // Held only for headless/test pop-outs; live GPUI pop-outs own their single
    // `WindowSubscription` inside `PopoutThreadView` so closing either drops it once.
    subscription: Option<WindowSubscription>,
    window_id: Option<WindowId>,
    window_handle: Option<AnyWindowHandle>,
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
        if !self.entries.values().any(|entry| entry.window_id.is_none()) {
            self.closed_window_ids.clear();
        }
    }

    pub fn register_pending_popout(&mut self, thread_ref: GlobalThreadRef) -> PopoutWindowId {
        let id = self.alloc_id();
        self.entries.insert(
            id,
            PopoutEntry {
                thread_ref,
                subscription: None,
                window_id: None,
                window_handle: None,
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
                subscription: Some(subscription),
                window_id: None,
                window_handle: None,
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
                    client,
                    subscription,
                    thread_ref,
                    theme,
                    driver,
                    catalog,
                    rt_handle,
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
        entry.window_id = Some(window_id);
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
        if let Some(entry) = self.entries.get_mut(&win_id) {
            entry.window_handle = Some(handle);
            true
        } else {
            false
        }
    }

    pub fn close_thread_window(&mut self, win_id: PopoutWindowId, cx: &mut App) -> bool {
        let Some(entry) = self.entries.remove(&win_id) else {
            self.prune_closed_window_ids();
            return false;
        };
        self.prune_closed_window_ids();
        if let Some(handle) = entry.window_handle {
            let _ = handle.update(cx, |_, window, _| window.remove_window());
        }
        true
    }

    pub fn close_by_window_id(&mut self, window_id: WindowId) -> Option<PopoutWindowId> {
        let matched = self
            .entries
            .iter()
            .find(|(_, entry)| entry.window_id == Some(window_id))
            .map(|(id, _)| *id);
        if let Some(id) = matched {
            self.entries.remove(&id);
            self.prune_closed_window_ids();
            return Some(id);
        }
        if self.entries.values().any(|entry| entry.window_id.is_none()) {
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
        self.entries.get_mut(&win_id)?.subscription.as_mut()
    }
}

pub struct PopoutThreadView {
    client: Arc<LocalDaemonClient>,
    rt_handle: Option<Handle>,
    thread_ref: GlobalThreadRef,
    theme: OpenCodePlexTheme,
    timeline: Entity<TimelineView>,
    inspector: Entity<InspectorView>,
    diff_request_gen: RequestGeneration,
    notice: Option<UiNotice>,
    _subscriptions: Vec<Subscription>,
    _stream_task: Task<()>,
}

impl PopoutThreadView {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        client: Arc<LocalDaemonClient>,
        mut subscription: WindowSubscription,
        thread_ref: GlobalThreadRef,
        theme: OpenCodePlexTheme,
        driver: DriverKind,
        catalog: Vec<ThreadSummary>,
        rt_handle: Option<Handle>,
        cx: &mut Context<Self>,
    ) -> Self {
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
                match result {
                    Ok(page) => {
                        if view.thread_ref == thread_ref {
                            view.timeline.update(cx, |tl, cx| {
                                tl.controller_mut().apply_page(&page);
                                cx.notify();
                            });
                        }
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
        let TimelineViewEvent::ActionRequested(action) = event else {
            if let TimelineViewEvent::JumpToThread(target) = event {
                self.notice = Some(UiNotice::info(format!(
                    "Thread jump target {target} is available in the primary window."
                )));
                cx.notify();
            }
            return;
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
                        let note = apply_action_outcome(tl, outcome);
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
