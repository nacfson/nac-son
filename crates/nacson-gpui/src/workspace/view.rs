use std::collections::BTreeSet;
use std::sync::Arc;

use gpui::{
    AppContext, Context, Entity, FocusHandle, Focusable, FontWeight, InteractiveElement,
    IntoElement, KeyDownEvent, ParentElement, Render, SharedString, StatefulInteractiveElement,
    Styled, Subscription, Task, Window, WindowId, div, px, rgba,
};
use nacson_proto::{EnvironmentId, GlobalThreadRef, ThreadId, ThreadSummary};
use tokio::runtime::Handle;

use crate::client::{ClientStreamEvent, LocalDaemonClient, WindowSubscription};
use crate::inspector::{HermesStatus, InspectorController, InspectorEvent, InspectorView, TerminalGridAdapter};
use crate::sidebar::{SidebarEvent, SidebarView};
use crate::theme::{FontMode, OpenCodePlexTheme, ThemePolarity};
use crate::timeline::{TimelineController, TimelineView, TimelineViewEvent, UiNotice, UserThreadAction};

use super::actions::{
    apply_action_outcome, dispatch_expand_patch, dispatch_refresh_diff, dispatch_timeline_action,
    render_bar_button, render_notice_strip, spawn_on_tokio,
};
use super::palette::{CommandPaletteItem, PaletteAction, default_palette_items, filter_palette};
use super::popout::PopoutWindowRegistry;
use super::{
    PALETTE_META_FONT_PX, PALETTE_TITLE_FONT_PX, WORKSPACE_BAR_FONT_PX, WorkspaceKeyAction,
    WorkspaceLayout, WorkspaceState, classify_workspace_key, default_driver,
};

const INSPECTOR_DEFAULT_WIDTH_PX: f32 = 520.0;
const PALETTE_MODAL_WIDTH_PX: f32 = 560.0;
const PALETTE_LIST_MAX_HEIGHT_PX: f32 = 360.0;

pub struct WorkspaceView {
    state: WorkspaceState,
    registry: PopoutWindowRegistry,
    rt_handle: Option<Handle>,
    sidebar: Entity<SidebarView>,
    timeline: Entity<TimelineView>,
    inspector: Entity<InspectorView>,
    catalog: Vec<ThreadSummary>,
    focus_handle: FocusHandle,
    notice: Option<UiNotice>,
    _subscriptions: Vec<Subscription>,
    _stream_task: Option<Task<()>>,
}

impl Focusable for WorkspaceView {
    fn focus_handle(&self, _cx: &gpui::App) -> FocusHandle {
        self.focus_handle.clone()
    }
}

impl WorkspaceView {
    pub fn new(
        client: Arc<LocalDaemonClient>,
        state: WorkspaceState,
        rt_handle: Option<Handle>,
        initial_notice: Option<UiNotice>,
        cx: &mut Context<Self>,
    ) -> Self {
        let subscription = client.subscribe_window();
        Self::with_subscription(client, subscription, state, rt_handle, initial_notice, cx)
    }

    pub fn with_subscription(
        client: Arc<LocalDaemonClient>,
        mut subscription: WindowSubscription,
        state: WorkspaceState,
        rt_handle: Option<Handle>,
        initial_notice: Option<UiNotice>,
        cx: &mut Context<Self>,
    ) -> Self {
        let theme = state.theme();
        let initial_thread = state
            .selected_thread
            .clone()
            .unwrap_or_else(|| GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("inbox")));
        let connected = subscription.is_connected();

        let sidebar = cx.new(|_| {
            let mut view = SidebarView::new(theme);
            if !connected {
                let mut offline = BTreeSet::new();
                offline.insert(EnvironmentId::local());
                view.set_offline_environments(offline);
            }
            view
        });
        let timeline = cx.new(|cx| {
            let ctrl = TimelineController::new(Arc::clone(&client), initial_thread.clone(), default_driver());
            TimelineView::new(theme, ctrl).with_focus_handle(cx.focus_handle())
        });
        let inspector = cx.new(|_| {
            let ctrl = InspectorController::new(Arc::clone(&client), initial_thread.clone());
            let mut hermes = HermesStatus::local_default();
            hermes.environment_id = initial_thread.environment_id;
            hermes.online = connected;
            InspectorView::new(theme, ctrl, TerminalGridAdapter::new(80, 24), hermes)
        });

        let sidebar_sub = cx.subscribe(&sidebar, Self::on_sidebar_event);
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
                        view.refresh_catalog(cx);
                    }
                    ClientStreamEvent::ResyncRequired => {
                        view.refresh_catalog(cx);
                        if let Some(active) = view.state.selected_thread.clone() {
                            view.load_thread(active, cx);
                        }
                    }
                });
                if updated.is_err() {
                    break;
                }
            }
        });

        let focus_handle = cx.focus_handle();
        let mut view = Self {
            state,
            registry: PopoutWindowRegistry::new(client),
            rt_handle,
            sidebar,
            timeline,
            inspector,
            catalog: Vec::new(),
            focus_handle,
            notice: initial_notice,
            _subscriptions: vec![sidebar_sub, timeline_sub, inspector_sub],
            _stream_task: Some(stream_task),
        };
        if connected {
            view.refresh_catalog(cx);
        }
        view
    }

    pub fn state(&self) -> &WorkspaceState {
        &self.state
    }

    pub fn registry(&self) -> &PopoutWindowRegistry {
        &self.registry
    }

    pub fn registry_mut(&mut self) -> &mut PopoutWindowRegistry {
        &mut self.registry
    }

    pub fn on_window_closed(&mut self, window_id: WindowId, cx: &mut Context<Self>) {
        if self.registry.close_by_window_id(window_id).is_some() {
            cx.notify();
        }
    }

    pub fn palette_items(&self) -> Vec<CommandPaletteItem> {
        default_palette_items(&self.catalog)
    }

    fn sync_theme(&mut self, cx: &mut Context<Self>) {
        let theme = self.state.theme();
        self.sidebar.update(cx, |view, cx| {
            view.set_theme(theme);
            cx.notify();
        });
        self.timeline.update(cx, |view, cx| {
            view.set_theme(theme);
            cx.notify();
        });
        self.inspector.update(cx, |view, cx| {
            view.set_theme(theme);
            cx.notify();
        });
        cx.notify();
    }

    fn refresh_catalog(&mut self, cx: &mut Context<Self>) {
        let Some(rt) = self.rt_handle.as_ref() else {
            return;
        };
        let client = Arc::clone(self.registry.client());
        let rx = spawn_on_tokio(rt, async move { client.fetch_catalog().await });
        cx.spawn(async move |this, cx| {
            let Ok(result) = rx.await else {
                return;
            };
            let _ = this.update(cx, |view, cx| {
                match result {
                    Ok(summaries) => {
                        let list = summaries.as_ref().clone();
                        view.catalog = list.clone();
                        view.sidebar.update(cx, |sb, cx| {
                            sb.set_summaries(list.clone());
                            sb.set_offline_environments(BTreeSet::new());
                            cx.notify();
                        });
                        view.timeline.update(cx, |tl, cx| {
                            tl.set_catalog(list.clone());
                            cx.notify();
                        });
                        if view.state.selected_thread.is_none()
                            && let Some(first) = list.first()
                        {
                            view.select_thread(first.thread_ref.clone(), cx);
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
    }

    fn select_thread(&mut self, thread_ref: GlobalThreadRef, cx: &mut Context<Self>) {
        self.state.select_thread(Some(thread_ref.clone()));
        let client = Arc::clone(self.registry.client());
        self.sidebar.update(cx, |sb, cx| {
            sb.select_thread(Some(thread_ref.clone()));
            cx.notify();
        });
        self.timeline.update(cx, |tl, cx| {
            *tl.controller_mut() =
                TimelineController::new(Arc::clone(&client), thread_ref.clone(), default_driver());
            cx.notify();
        });
        self.inspector.update(cx, |insp, cx| {
            *insp.controller_mut() = InspectorController::new(Arc::clone(&client), thread_ref.clone());
            let mut hermes = insp.hermes().clone();
            hermes.environment_id = thread_ref.environment_id.clone();
            insp.set_hermes(hermes);
            cx.notify();
        });
        self.load_thread(thread_ref, cx);
        cx.notify();
    }

    fn load_thread(&mut self, thread_ref: GlobalThreadRef, cx: &mut Context<Self>) {
        let Some(rt) = self.rt_handle.as_ref() else {
            return;
        };
        let client = Arc::clone(self.registry.client());
        let page_thread = thread_ref.clone();
        let rx = spawn_on_tokio(rt, async move {
            let page = client.fetch_thread_page(&page_thread).await;
            (page_thread, page)
        });
        cx.spawn(async move |this, cx| {
            let Ok((loaded_ref, result)) = rx.await else {
                return;
            };
            let _ = this.update(cx, |view, cx| {
                if view.state.selected_thread.as_ref() != Some(&loaded_ref) {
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
        self.refresh_diffs(thread_ref, cx);
    }

    fn refresh_diffs(&mut self, thread_ref: GlobalThreadRef, cx: &mut Context<Self>) {
        let Some(rt) = self.rt_handle.as_ref() else {
            return;
        };
        let rx = dispatch_refresh_diff(rt, Arc::clone(self.registry.client()), thread_ref);
        cx.spawn(async move |this, cx| {
            let Ok((loaded_ref, outcome)) = rx.await else {
                return;
            };
            let _ = this.update(cx, |view, cx| {
                if view.state.selected_thread.as_ref() != Some(&loaded_ref) {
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

    fn popout_active_thread(&mut self, cx: &mut Context<Self>) {
        let Some(thread_ref) = self.state.selected_thread.clone() else {
            self.notice = Some(UiNotice::warning("Select a thread before popping out a window."));
            cx.notify();
            return;
        };
        let driver = self
            .timeline
            .read_with(cx, |tl, _| tl.controller().current_driver().clone());
        let theme = self.state.theme();
        let catalog = self.catalog.clone();
        let rt_handle = self.rt_handle.clone();
        let (win_id, task) =
            self.registry
                .open_thread_window(thread_ref, theme, driver, catalog, rt_handle, cx);
        cx.spawn(async move |this, cx| {
            let result = task.await;
            let _ = this.update(cx, |view, cx| {
                match result {
                    Ok(handle) => {
                        if !view.registry.attach_window_handle(win_id, handle.into()) {
                            let _ = handle.update(cx, |_, window, _| window.remove_window());
                        }
                    }
                    Err(err) => {
                        view.registry.close_popout(win_id);
                        view.notice = Some(UiNotice::error(format!(
                            "Failed to open pop-out window: {err}"
                        )));
                    }
                }
                cx.notify();
            });
        })
        .detach();
        cx.notify();
    }

    fn execute_palette_action(&mut self, action: PaletteAction, cx: &mut Context<Self>) {
        self.state.apply_palette_action(&action);
        match action {
            PaletteAction::ToggleThemePolarity | PaletteAction::ToggleFontMode => {
                self.sync_theme(cx);
            }
            PaletteAction::ToggleWorkspaceLayout => {
                cx.notify();
            }
            PaletteAction::PopoutActiveThread => {
                self.popout_active_thread(cx);
            }
            PaletteAction::RefreshCatalog => {
                self.refresh_catalog(cx);
            }
            PaletteAction::JumpToThread(thread_ref) => {
                self.select_thread(thread_ref, cx);
            }
            PaletteAction::SwitchInspectorTab(tab) => {
                self.state.layout = WorkspaceLayout::ThreePaneSplit;
                self.inspector.update(cx, |insp, cx| {
                    insp.set_active_tab(tab);
                    cx.notify();
                });
                cx.notify();
            }
        }
    }

    fn on_sidebar_event(
        &mut self,
        _emitter: Entity<SidebarView>,
        event: &SidebarEvent,
        cx: &mut Context<Self>,
    ) {
        match event {
            SidebarEvent::ThreadSelected(thread_ref) => {
                self.select_thread(thread_ref.clone(), cx);
            }
            SidebarEvent::NewWorktreeRequested => {
                self.notice = Some(UiNotice::info(
                    "Use Ctrl+K to switch threads or start worktrees via nacsond.",
                ));
                cx.notify();
            }
            SidebarEvent::HostFilterChanged(_) | SidebarEvent::WorkingShelfToggled(_) => {}
        }
    }

    fn on_timeline_event(
        &mut self,
        _emitter: Entity<TimelineView>,
        event: &TimelineViewEvent,
        cx: &mut Context<Self>,
    ) {
        match event {
            TimelineViewEvent::JumpToThread(target) => {
                self.select_thread(target.clone(), cx);
            }
            TimelineViewEvent::ActionRequested(UserThreadAction::JumpToThread(target)) => {
                self.select_thread(target.clone(), cx);
            }
            TimelineViewEvent::ActionRequested(action) => {
                let Some(rt) = self.rt_handle.as_ref() else {
                    return;
                };
                let client = Arc::clone(self.registry.client());
                let rx = self
                    .timeline
                    .read_with(cx, |tl, _| dispatch_timeline_action(rt, client, tl, action.clone()));
                cx.spawn(async move |this, cx| {
                    let Ok(outcome) = rx.await else {
                        return;
                    };
                    let _ = this.update(cx, |view, cx| {
                        let notice = view.timeline.update(cx, |tl, cx| {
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
            TimelineViewEvent::CopyReferenceRequested(value) => {
                self.notice = Some(UiNotice::info(format!("Reference ready: {value}")));
                cx.notify();
            }
            TimelineViewEvent::MentionSelected(_) | TimelineViewEvent::NoticeDismissed => {}
        }
    }

    fn on_inspector_event(
        &mut self,
        _emitter: Entity<InspectorView>,
        event: &InspectorEvent,
        cx: &mut Context<Self>,
    ) {
        match event {
            InspectorEvent::RefreshDiffRequested => {
                if let Some(active) = self.state.selected_thread.clone() {
                    self.refresh_diffs(active, cx);
                }
            }
            InspectorEvent::ExpandFilePatchRequested(rel_path) => {
                let (Some(rt), Some(active)) = (
                    self.rt_handle.as_ref(),
                    self.state.selected_thread.clone(),
                ) else {
                    return;
                };
                let entries = self.inspector.read_with(cx, |insp, _| {
                    insp.controller()
                        .files()
                        .iter()
                        .map(|file| file.entry.clone())
                        .collect()
                });
                let rx = dispatch_expand_patch(
                    rt,
                    Arc::clone(self.registry.client()),
                    active,
                    entries,
                    rel_path.clone(),
                );
                cx.spawn(async move |this, cx| {
                    let Ok((loaded_ref, outcome)) = rx.await else {
                        return;
                    };
                    let _ = this.update(cx, |view, cx| {
                        if view.state.selected_thread.as_ref() != Some(&loaded_ref) {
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
            _ => {}
        }
    }

    fn handle_key_down(
        &mut self,
        event: &KeyDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let mods = &event.keystroke.modifiers;
        let action = classify_workspace_key(
            self.state.palette_open,
            &event.keystroke.key,
            event.keystroke.key_char.as_deref(),
            mods.control,
            mods.platform,
            mods.alt,
        );
        match action {
            WorkspaceKeyAction::TogglePalette => {
                self.state.toggle_palette();
                if self.state.palette_open {
                    window.focus(&self.focus_handle, cx);
                } else {
                    let tl_focus = self.timeline.read_with(cx, |tl, app| tl.focus_handle(app));
                    window.focus(&tl_focus, cx);
                }
                cx.stop_propagation();
                cx.notify();
            }
            WorkspaceKeyAction::ClosePalette => {
                self.state.close_palette();
                let tl_focus = self.timeline.read_with(cx, |tl, app| tl.focus_handle(app));
                window.focus(&tl_focus, cx);
                cx.stop_propagation();
                cx.notify();
            }
            WorkspaceKeyAction::PaletteMove(delta) => {
                let items = self.palette_items();
                let filtered = filter_palette(&self.state.palette_query, &items);
                self.state.move_palette_selection(delta, filtered.len());
                cx.stop_propagation();
                cx.notify();
            }
            WorkspaceKeyAction::PaletteBackspace => {
                self.state.pop_palette_char();
                cx.stop_propagation();
                cx.notify();
            }
            WorkspaceKeyAction::PaletteChar(ch) => {
                self.state.push_palette_char(&ch);
                cx.stop_propagation();
                cx.notify();
            }
            WorkspaceKeyAction::PaletteExecute => {
                let items = self.palette_items();
                let filtered = filter_palette(&self.state.palette_query, &items);
                if let Some(selected) = self.state.selected_palette_item(&filtered, &items) {
                    let selected_action = selected.action.clone();
                    self.execute_palette_action(selected_action, cx);
                } else {
                    self.state.close_palette();
                }
                let tl_focus = self.timeline.read_with(cx, |tl, app| tl.focus_handle(app));
                window.focus(&tl_focus, cx);
                cx.stop_propagation();
                cx.notify();
            }
            WorkspaceKeyAction::Ignore => {}
        }
    }

    fn render_top_bar(&self, theme: OpenCodePlexTheme, cx: &mut Context<Self>) -> impl IntoElement {
        let polarity_label = match self.state.polarity {
            ThemePolarity::Paper => "Paper",
            ThemePolarity::Charcoal => "Charcoal",
        };
        let font_label = match self.state.font_mode {
            FontMode::PlexSeries => "Plex Series",
            FontMode::PurePlexMono => "Plex Mono",
        };
        let popouts = self.registry.active_popout_count();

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
                    .child(self.state.layout.label()),
            );

        if let Some(active) = &self.state.selected_thread {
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
                self.state.palette_open,
                theme,
                cx.listener(|this, _event, window, cx| {
                    this.state.toggle_palette();
                    if this.state.palette_open {
                        window.focus(&this.focus_handle, cx);
                    } else {
                        let tl_focus = this.timeline.read_with(cx, |tl, app| tl.focus_handle(app));
                        window.focus(&tl_focus, cx);
                    }
                    cx.notify();
                }),
            ))
            .child(render_bar_button(
                "workspace-polarity-btn",
                polarity_label,
                false,
                theme,
                cx.listener(|this, _event, _window, cx| {
                    this.state.toggle_polarity();
                    this.sync_theme(cx);
                }),
            ))
            .child(render_bar_button(
                "workspace-font-btn",
                font_label,
                false,
                theme,
                cx.listener(|this, _event, _window, cx| {
                    this.state.toggle_font_mode();
                    this.sync_theme(cx);
                }),
            ))
            .child(render_bar_button(
                "workspace-layout-btn",
                self.state.layout.label(),
                self.state.layout == WorkspaceLayout::TwoPaneFocused,
                theme,
                cx.listener(|this, _event, _window, cx| {
                    this.state.toggle_layout();
                    cx.notify();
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

    fn render_palette_overlay(
        &self,
        theme: OpenCodePlexTheme,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let items = self.palette_items();
        let filtered = filter_palette(&self.state.palette_query, &items);
        let selected_pos = self
            .state
            .palette_selected
            .min(filtered.len().saturating_sub(1));

        let backdrop = div()
            .id("palette-backdrop")
            .absolute()
            .inset_0()
            .bg(rgba(0x1614_1488))
            .on_click(cx.listener(|this, _event, window, cx| {
                this.state.close_palette();
                let tl_focus = this.timeline.read_with(cx, |tl, app| tl.focus_handle(app));
                window.focus(&tl_focus, cx);
                cx.notify();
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
                    .text_color(if self.state.palette_query.is_empty() {
                        theme.muted_ink_color()
                    } else {
                        theme.ink_color()
                    })
                    .child(if self.state.palette_query.is_empty() {
                        "Type a command or thread name...".to_owned()
                    } else {
                        self.state.palette_query.clone()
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
                        let tl_focus = this.timeline.read_with(cx, |tl, app| tl.focus_handle(app));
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
}

impl Render for WorkspaceView {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = self.state.theme();
        let mut panes = div()
            .flex()
            .flex_row()
            .flex_1()
            .min_h_0()
            .min_w_0()
            .child(self.sidebar.clone())
            .child(div().flex_1().min_w_0().h_full().child(self.timeline.clone()));

        if self.state.layout == WorkspaceLayout::ThreePaneSplit {
            panes = panes.child(
                div()
                    .w(px(INSPECTOR_DEFAULT_WIDTH_PX))
                    .flex_shrink_0()
                    .h_full()
                    .child(self.inspector.clone()),
            );
        }

        // Capture phase lets Ctrl+K and palette navigation preempt focused child inputs.
        let mut root = div()
            .id("workspace-root")
            .relative()
            .track_focus(&self.focus_handle)
            .capture_key_down(cx.listener(Self::handle_key_down))
            .flex()
            .flex_col()
            .size_full()
            .bg(theme.canvas_color())
            .text_color(theme.ink_color())
            .child(self.render_top_bar(theme, cx));

        if let Some(notice) = &self.notice {
            root = root.child(render_notice_strip(
                "workspace-notice-dismiss",
                notice,
                theme,
                cx.listener(|this, _event, _window, cx| {
                    this.notice = None;
                    cx.notify();
                }),
            ));
        }

        root = root.child(panes);

        if self.state.palette_open {
            root = root.child(self.render_palette_overlay(theme, cx));
        }

        root
    }
}
