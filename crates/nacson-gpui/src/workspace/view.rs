use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use gpui::{
    AnyWindowHandle, AppContext, ClipboardItem, Context, Entity, FocusHandle, Focusable,
    InteractiveElement, IntoElement, KeyDownEvent, ParentElement, Render, Styled, Subscription,
    Task, Window, WindowId, div, px,
};
use nacson_proto::{EnvironmentId, GlobalThreadRef, RpcError, ThreadId, ThreadSummary};
use tokio::runtime::Handle;

use crate::client::{ClientError, ClientStreamEvent, LocalDaemonClient, WindowSubscription};
use crate::inspector::{
    HermesStatus, InspectorController, InspectorEvent, InspectorView, TerminalGridAdapter,
};
use crate::sidebar::{SidebarEvent, SidebarView};
use crate::timeline::{
    TimelineController, TimelineDraftState, TimelineView, TimelineViewEvent, UiNotice,
    UserThreadAction,
};

use super::actions::{
    RequestGeneration, apply_action_outcome, apply_hunk_stage_failure,
    delta_affects_catalog_summary, dispatch_create_worktree, dispatch_expand_patch,
    dispatch_refresh_diff, dispatch_stage_hunk, dispatch_timeline_action, render_notice_strip,
    resolve_default_worktree_target, spawn_on_tokio,
};
use super::chrome::{render_palette_overlay, render_top_bar};
use super::palette::{CommandPaletteItem, PaletteAction, default_palette_items, filter_palette};
use super::popout::PopoutWindowRegistry;
use super::{
    WorkspaceKeyAction, WorkspaceLayout, WorkspaceState, classify_workspace_key, default_driver,
    switch_thread_draft,
};

const INSPECTOR_DEFAULT_WIDTH_PX: f32 = 520.0;

pub struct WorkspaceView {
    state: WorkspaceState,
    registry: PopoutWindowRegistry,
    rt_handle: Option<Handle>,
    sidebar: Entity<SidebarView>,
    timeline: Entity<TimelineView>,
    inspector: Entity<InspectorView>,
    catalog: Vec<ThreadSummary>,
    drafts: HashMap<GlobalThreadRef, TimelineDraftState>,
    offline_environments: BTreeSet<EnvironmentId>,
    catalog_refresh_in_flight: bool,
    catalog_refresh_pending: bool,
    catalog_request_gen: RequestGeneration,
    thread_request_gen: RequestGeneration,
    diff_request_gen: RequestGeneration,
    next_worktree_seq: u64,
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

        let mut initial_offline = BTreeSet::new();
        if !connected {
            initial_offline.insert(EnvironmentId::local());
        }
        let sidebar = cx.new(|_| {
            let mut view = SidebarView::new(theme);
            if !initial_offline.is_empty() {
                view.set_offline_environments(initial_offline.clone());
            }
            view
        });
        let timeline = cx.new(|cx| {
            let ctrl =
                TimelineController::new(Arc::clone(&client), initial_thread.clone(), default_driver());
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
                        let affects_catalog = delta_affects_catalog_summary(&delta.body);
                        view.timeline.update(cx, |tl, cx| {
                            tl.controller_mut().apply_event(*delta);
                            cx.notify();
                        });
                        if affects_catalog {
                            view.refresh_catalog(cx);
                        }
                    }
                    ClientStreamEvent::ResyncRequired => {
                        view.set_env_offline(EnvironmentId::local(), false, cx);
                        view.inspector.update(cx, |insp, cx| {
                            let mut hermes = insp.hermes().clone();
                            hermes.online = true;
                            insp.set_hermes(hermes);
                            cx.notify();
                        });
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
            drafts: HashMap::new(),
            offline_environments: initial_offline,
            catalog_refresh_in_flight: false,
            catalog_refresh_pending: false,
            catalog_request_gen: RequestGeneration::new(),
            thread_request_gen: RequestGeneration::new(),
            diff_request_gen: RequestGeneration::new(),
            next_worktree_seq: 0,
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

    pub fn timeline(&self) -> &Entity<TimelineView> {
        &self.timeline
    }

    pub fn sidebar(&self) -> &Entity<SidebarView> {
        &self.sidebar
    }

    pub fn inspector(&self) -> &Entity<InspectorView> {
        &self.inspector
    }

    pub fn offline_environments(&self) -> &BTreeSet<EnvironmentId> {
        &self.offline_environments
    }

    pub fn set_env_offline(
        &mut self,
        env_id: EnvironmentId,
        offline: bool,
        cx: &mut Context<Self>,
    ) {
        let changed = if offline {
            self.offline_environments.insert(env_id)
        } else {
            self.offline_environments.remove(&env_id)
        };
        if changed {
            let snapshot = self.offline_environments.clone();
            self.sidebar.update(cx, |sb, cx| {
                sb.set_offline_environments(snapshot);
                cx.notify();
            });
        }
    }

    pub fn apply_catalog_summaries(
        &mut self,
        list: Vec<ThreadSummary>,
        cx: &mut Context<Self>,
    ) {
        self.catalog = list.clone();
        self.offline_environments.remove(&EnvironmentId::local());
        let offline = self.offline_environments.clone();
        self.sidebar.update(cx, |sb, cx| {
            sb.set_summaries(list.clone());
            sb.set_offline_environments(offline);
            cx.notify();
        });
        self.timeline.update(cx, |tl, cx| {
            tl.set_catalog(list.clone());
            cx.notify();
        });
        if self.state.selected_thread.is_none()
            && let Some(first) = list.first()
        {
            self.select_thread(first.thread_ref.clone(), cx);
        }
    }

    pub fn on_window_closed(&mut self, window_id: WindowId, cx: &mut Context<Self>) {
        if self.registry.close_by_window_id(window_id).is_some() {
            cx.notify();
        }
    }

    pub fn palette_items(&self) -> Vec<CommandPaletteItem> {
        default_palette_items(&self.catalog)
    }

    pub(super) fn toggle_palette_from_chrome(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.state.toggle_palette();
        if self.state.palette_open {
            window.focus(&self.focus_handle, cx);
        } else {
            let tl_focus = self.timeline.read_with(cx, |tl, app| tl.focus_handle(app));
            window.focus(&tl_focus, cx);
        }
        cx.notify();
    }

    pub(super) fn close_palette_and_focus_timeline(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.state.close_palette();
        let tl_focus = self.timeline.read_with(cx, |tl, app| tl.focus_handle(app));
        window.focus(&tl_focus, cx);
        cx.notify();
    }

    pub(super) fn toggle_polarity_from_chrome(&mut self, cx: &mut Context<Self>) {
        self.state.toggle_polarity();
        self.sync_theme(cx);
    }

    pub(super) fn toggle_font_from_chrome(&mut self, cx: &mut Context<Self>) {
        self.state.toggle_font_mode();
        self.sync_theme(cx);
    }

    pub(super) fn toggle_layout_from_chrome(&mut self, cx: &mut Context<Self>) {
        self.state.toggle_layout();
        cx.notify();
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
        if self.catalog_refresh_in_flight {
            self.catalog_refresh_pending = true;
            return;
        }
        self.catalog_refresh_in_flight = true;
        self.catalog_refresh_pending = false;
        let generation = self.catalog_request_gen.advance();
        let client = Arc::clone(self.registry.client());
        let rx = spawn_on_tokio(rt, async move { client.fetch_catalog().await });
        cx.spawn(async move |this, cx| {
            let result = rx.await;
            let _ = this.update(cx, |view, cx| {
                if !view.catalog_request_gen.is_current(generation) {
                    return;
                }
                view.catalog_refresh_in_flight = false;
                if let Ok(outcome) = result {
                    match outcome {
                        Ok(summaries) => {
                            let list = summaries.as_ref().clone();
                            view.apply_catalog_summaries(list, cx);
                        }
                        Err(err) => {
                            if let ClientError::Rpc(RpcError::EnvironmentOffline {
                                ref environment_id,
                            }) = err
                            {
                                view.set_env_offline(environment_id.clone(), true, cx);
                            }
                            view.notice = Some(UiNotice::error(err.to_string()));
                        }
                    }
                }
                if view.catalog_refresh_pending {
                    view.catalog_refresh_pending = false;
                    view.refresh_catalog(cx);
                }
                cx.notify();
            });
        })
        .detach();
    }

    fn select_thread(&mut self, thread_ref: GlobalThreadRef, cx: &mut Context<Self>) {
        let outgoing = self.state.selected_thread.clone();
        if outgoing.as_ref() == Some(&thread_ref) {
            return;
        }
        let _ = self.thread_request_gen.advance();
        let _ = self.diff_request_gen.advance();
        self.state.select_thread(Some(thread_ref.clone()));
        let client = Arc::clone(self.registry.client());
        self.sidebar.update(cx, |sb, cx| {
            sb.select_thread(Some(thread_ref.clone()));
            cx.notify();
        });
        self.timeline.update(cx, |tl, cx| {
            switch_thread_draft(&mut self.drafts, outgoing.as_ref(), &thread_ref, tl);
            *tl.controller_mut() =
                TimelineController::new(Arc::clone(&client), thread_ref.clone(), default_driver());
            cx.notify();
        });
        self.inspector.update(cx, |insp, cx| {
            *insp.controller_mut() =
                InspectorController::new(Arc::clone(&client), thread_ref.clone());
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
        let generation = self.thread_request_gen.advance();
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
                if view.state.selected_thread.as_ref() != Some(&loaded_ref)
                    || !view.thread_request_gen.is_current(generation)
                {
                    return;
                }
                match result {
                    Ok(page) => {
                        view.set_env_offline(loaded_ref.environment_id.clone(), false, cx);
                        view.timeline.update(cx, |tl, cx| {
                            tl.controller_mut().apply_page(&page);
                            cx.notify();
                        });
                    }
                    Err(err) => {
                        if let ClientError::Rpc(RpcError::EnvironmentOffline {
                            ref environment_id,
                        }) = err
                        {
                            view.set_env_offline(environment_id.clone(), true, cx);
                        }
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
        let generation = self.diff_request_gen.advance();
        let rx = dispatch_refresh_diff(rt, Arc::clone(self.registry.client()), thread_ref);
        cx.spawn(async move |this, cx| {
            let Ok((loaded_ref, outcome)) = rx.await else {
                return;
            };
            let _ = this.update(cx, |view, cx| {
                if view.state.selected_thread.as_ref() != Some(&loaded_ref)
                    || !view.diff_request_gen.is_current(generation)
                {
                    return;
                }
                match outcome {
                    Ok(files) => {
                        view.set_env_offline(loaded_ref.environment_id.clone(), false, cx);
                        view.inspector.update(cx, |insp, cx| {
                            insp.controller_mut().apply_diff_snapshot(files);
                            cx.notify();
                        });
                    }
                    Err(notice) => {
                        if let Some(env_id) = notice.offline_environment.clone() {
                            view.set_env_offline(env_id, true, cx);
                        }
                        view.notice = Some(UiNotice::error(notice.message));
                    }
                }
                cx.notify();
            });
        })
        .detach();
    }

    pub(super) fn popout_active_thread(&mut self, cx: &mut Context<Self>) {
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
                        let any_handle: AnyWindowHandle = handle.into();
                        let is_open = cx.windows().contains(&any_handle);
                        if !view
                            .registry
                            .attach_window_handle(win_id, any_handle, is_open)
                            && is_open
                        {
                            let _ = handle.update(cx, |_, window, _| window.remove_window());
                        }
                    }
                    Err(err) => {
                        view.registry.fail_open_popout(win_id);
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

    pub(super) fn execute_palette_action(&mut self, action: PaletteAction, cx: &mut Context<Self>) {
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
                let Some(rt) = self.rt_handle.as_ref() else {
                    self.notice = Some(UiNotice::warning(
                        "Cannot create worktree thread without an active daemon runtime.",
                    ));
                    cx.notify();
                    return;
                };
                let millis = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |d| d.as_millis());
                let (thread_id, branch, project_id, worktree_path) = loop {
                    self.next_worktree_seq = self.next_worktree_seq.wrapping_add(1);
                    let slug = format!("wt-{millis}-{}", self.next_worktree_seq);
                    let candidate = ThreadId::from(slug.as_str());
                    if !self
                        .catalog
                        .iter()
                        .any(|s| s.thread_ref.environment_id == EnvironmentId::local() && s.thread_ref.thread_id == candidate)
                    {
                        let (project_id, worktree_path) = resolve_default_worktree_target(&slug);
                        break (candidate, format!("feat/{slug}"), project_id, worktree_path);
                    }
                };
                let rx = dispatch_create_worktree(
                    rt,
                    Arc::clone(self.registry.client()),
                    thread_id,
                    branch,
                    project_id,
                    worktree_path,
                );
                cx.spawn(async move |this, cx| {
                    let Ok(result) = rx.await else {
                        return;
                    };
                    let _ = this.update(cx, |view, cx| {
                        match result {
                            Ok(thread_ref) => {
                                view.set_env_offline(EnvironmentId::local(), false, cx);
                                view.refresh_catalog(cx);
                                view.select_thread(thread_ref, cx);
                            }
                            Err(notice) => {
                                if let Some(env_id) = notice.offline_environment.clone() {
                                    view.set_env_offline(env_id, true, cx);
                                }
                                view.notice = Some(notice);
                            }
                        }
                        cx.notify();
                    });
                })
                .detach();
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
                let rx = self.timeline.read_with(cx, |tl, _| {
                    dispatch_timeline_action(rt, client, tl, action.clone())
                });
                cx.spawn(async move |this, cx| {
                    let Ok(outcome) = rx.await else {
                        return;
                    };
                    let _ = this.update(cx, |view, cx| {
                        if let Some(env_id) = outcome
                            .notice
                            .as_ref()
                            .and_then(|note| note.offline_environment.clone())
                        {
                            view.set_env_offline(env_id, true, cx);
                        } else if outcome.succeeded {
                            view.set_env_offline(outcome.thread_ref.environment_id.clone(), false, cx);
                        }
                        let drafts = &mut view.drafts;
                        let notice = view.timeline.update(cx, |tl, cx| {
                            let note = apply_action_outcome(tl, Some(drafts), outcome);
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
                cx.write_to_clipboard(ClipboardItem::new_string(value.clone()));
                self.notice = Some(UiNotice::info(format!("Copied reference: {value}")));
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
                let rx = dispatch_expand_patch(
                    rt,
                    Arc::clone(self.registry.client()),
                    active,
                    rel_path.clone(),
                );
                cx.spawn(async move |this, cx| {
                    let Ok((loaded_ref, path, outcome)) = rx.await else {
                        return;
                    };
                    let _ = this.update(cx, |view, cx| {
                        if view.state.selected_thread.as_ref() != Some(&loaded_ref) {
                            return;
                        }
                        match outcome {
                            Ok(patch) => {
                                view.set_env_offline(loaded_ref.environment_id.clone(), false, cx);
                                let apply_err = view.inspector.update(cx, |insp, cx| {
                                    let res = insp
                                        .controller_mut()
                                        .apply_expanded_file_patch(&path, patch);
                                    cx.notify();
                                    res.err()
                                });
                                if let Some(err) = apply_err
                                    && !matches!(err, RpcError::NotFound(_))
                                {
                                    view.notice = Some(UiNotice::from_rpc_error(err));
                                }
                            }
                            Err(notice) => {
                                if let Some(env_id) = notice.offline_environment.clone() {
                                    view.set_env_offline(env_id, true, cx);
                                }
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
                        crate::inspector::InspectorNotice::error(
                            "Cannot stage hunk: daemon runtime is unavailable.",
                        ),
                        cx,
                    ));
                    cx.notify();
                    return;
                };
                let Some(active) = self.state.selected_thread.clone() else {
                    self.notice = Some(apply_hunk_stage_failure(
                        &self.inspector,
                        path,
                        hunk_header,
                        *staged,
                        true,
                        crate::inspector::InspectorNotice::error(
                            "Cannot stage hunk: no thread is selected.",
                        ),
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
                        crate::inspector::InspectorNotice::error(format!(
                            "Cannot stage hunk: patch not loaded for {path} ({hunk_header})."
                        )),
                        cx,
                    ));
                    cx.notify();
                    return;
                };
                let expected_diff_gen = self.diff_request_gen.current();
                let expected_path = path.clone();
                let expected_header = hunk_header.clone();
                let expected_staged = *staged;
                let expected_ref = active.clone();
                let rx = dispatch_stage_hunk(
                    rt,
                    Arc::clone(self.registry.client()),
                    active,
                    expected_path.clone(),
                    expected_header.clone(),
                    hunk_patch,
                    expected_staged,
                );
                cx.spawn(async move |this, cx| {
                    let result = rx.await;
                    let _ = this.update(cx, |view, cx| {
                        let Ok((loaded_ref, path, hunk_header, staged, outcome)) = result else {
                            if view.state.selected_thread.as_ref() != Some(&expected_ref) {
                                return;
                            }
                            let revert = view.diff_request_gen.is_current(expected_diff_gen);
                            view.notice = Some(apply_hunk_stage_failure(
                                &view.inspector,
                                &expected_path,
                                &expected_header,
                                expected_staged,
                                revert,
                                crate::inspector::InspectorNotice::error(
                                    "Hunk staging request failed unexpectedly.",
                                ),
                                cx,
                            ));
                            cx.notify();
                            return;
                        };
                        if view.state.selected_thread.as_ref() != Some(&loaded_ref) {
                            return;
                        }
                        match outcome {
                            Ok(()) => {
                                view.set_env_offline(loaded_ref.environment_id.clone(), false, cx);
                                view.inspector.update(cx, |insp, cx| {
                                    insp.controller_mut().clear_notice();
                                    cx.notify();
                                });
                            }
                            Err(notice) => {
                                if let Some(env_id) = notice.offline_environment.clone() {
                                    view.set_env_offline(env_id, true, cx);
                                }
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

    fn capture_palette_key_down(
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
                self.toggle_palette_from_chrome(window, cx);
                cx.stop_propagation();
            }
            WorkspaceKeyAction::ClosePalette => {
                self.close_palette_and_focus_timeline(window, cx);
                cx.stop_propagation();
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

        let mut root = div()
            .id("workspace-root")
            .relative()
            .track_focus(&self.focus_handle)
            .capture_key_down(cx.listener(Self::capture_palette_key_down))
            .flex()
            .flex_col()
            .size_full()
            .bg(theme.canvas_color())
            .text_color(theme.ink_color())
            .child(render_top_bar(self, theme, cx));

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
            root = root.child(render_palette_overlay(self, theme, cx));
        }

        root
    }
}
