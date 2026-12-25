use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use gpui::{ClipboardItem, TestAppContext};
use nacson_daemon::{DaemonConfig, DaemonHandle};
use nacson_gpui::client::LocalDaemonClient;
use nacson_gpui::inspector::{InspectorEvent, InspectorTab};
use nacson_gpui::sidebar::SidebarEvent;
use nacson_gpui::timeline::TimelineViewEvent;
use nacson_gpui::workspace::{WorkspaceState, WorkspaceView};
use nacson_proto::{
    DiffFileEntry, EnvironmentId, Etag, GlobalThreadRef, ProjectId, SeqCursor, ShelfBucket,
    ThreadId, ThreadKindTag, ThreadSummary,
};

fn sample_summary(env: &str, id: &str, title: &str, seq: u64) -> ThreadSummary {
    ThreadSummary::new_bounded(
        GlobalThreadRef::new(EnvironmentId::from(env), ThreadId::from(id)),
        title.to_owned(),
        ThreadKindTag::WorktreeAgent,
        Some(ProjectId::from("nac-son")),
        ShelfBucket::Working,
        false,
        false,
        None,
        Some((3, 1)),
        Etag::from_hash_hex(&format!("etag-{seq}")),
        SeqCursor(seq),
    )
}

#[gpui::test]
fn workspace_renders_clipboard_palette_pty_credits_and_preserves_remote_offline_hosts(
    cx: &mut TestAppContext,
) {
    let client = LocalDaemonClient::disconnected(PathBuf::from("/nonexistent/nacsond.sock"));
    let (workspace, cx) = cx.add_window_view(|_window, cx| {
        WorkspaceView::new(client, WorkspaceState::default(), None, None, cx)
    });
    cx.run_until_parked();

    let remote_env = EnvironmentId::from("remote-zot");
    workspace.update(cx, |view, cx| {
        view.set_env_offline(remote_env.clone(), true, cx);
        view.apply_catalog_summaries(
            vec![
                sample_summary("local", "wt-local", "feat/local", 10),
                sample_summary("remote-zot", "wt-remote", "feat/remote", 9),
            ],
            cx,
        );
        assert_eq!(
            view.offline_environments(),
            &BTreeSet::from([remote_env.clone()])
        );
        view.set_env_offline(remote_env.clone(), false, cx);
        assert!(view.offline_environments().is_empty());
    });
    cx.run_until_parked();

    let (timeline, inspector) = cx.read(|cx| {
        let view = workspace.read(cx);
        (view.timeline().clone(), view.inspector().clone())
    });

    cx.update(|_window, cx| {
        cx.write_to_clipboard(ClipboardItem::new_string("sentinel".to_owned()));
        timeline.update(cx, |_tl, cx| {
            cx.emit(TimelineViewEvent::CopyReferenceRequested(
                "@wt-local".to_owned(),
            ));
        });
    });
    cx.run_until_parked();

    let clipboard_text = cx.read(|cx| cx.read_from_clipboard().and_then(|item| item.text()));
    assert_eq!(clipboard_text.as_deref(), Some("@wt-local"));

    let replenished = Arc::new(Mutex::new(Vec::<usize>::new()));
    let replenished_sink = Arc::clone(&replenished);
    let _sub = cx.update(|_window, cx| {
        inspector.update(cx, |insp, cx| {
            insp.set_active_tab(InspectorTab::Pty);
            insp.ingest_pty_chunk(b"hello pty\r\n", cx);
        });
        cx.subscribe(&inspector, move |_insp, event: &InspectorEvent, _cx| {
            if let InspectorEvent::ReplenishPtyCredits { bytes } = event {
                replenished_sink.lock().unwrap().push(*bytes);
            }
        })
    });

    cx.update(|window, cx| {
        window.refresh();
        let _ = window.draw(cx);
        let ran = window.simulate_next_frame(cx);
        assert!(ran >= 1, "expected PTY credit callback scheduled on next frame");
    });
    cx.run_until_parked();

    let flushed = replenished.lock().unwrap().clone();
    assert!(
        flushed.iter().copied().sum::<usize>() >= b"hello pty\r\n".len(),
        "expected ReplenishPtyCredits after PTY chunk render, got {flushed:?}"
    );

    cx.update(|window, cx| {
        let focus = gpui::Focusable::focus_handle(timeline.read(cx), cx);
        window.focus(&focus, cx);
        let _ = window.draw(cx);
    });
    cx.run_until_parked();

    cx.simulate_keystrokes("ctrl-k");
    cx.run_until_parked();
    assert!(cx.read(|cx| workspace.read(cx).state().palette_open));

    cx.update(|window, cx| {
        let _ = window.draw(cx);
    });
    cx.run_until_parked();
    cx.simulate_keystrokes("escape");
    cx.run_until_parked();
    assert!(!cx.read(|cx| workspace.read(cx).state().palette_open));
}

#[gpui::test]
fn sidebar_new_worktree_dispatches_create_thread_to_daemon(cx: &mut TestAppContext) {
    cx.executor().allow_parking();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build tokio runtime");
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = DaemonConfig {
        state_dir: dir.path().join("state"),
        socket_path: dir.path().join("nacsond.sock"),
        loopback_port: 0,
        environment_id: EnvironmentId::local(),
    };
    let sock = cfg.socket_path.clone();
    let (daemon, client) = rt.block_on(async {
        let daemon = DaemonHandle::start(cfg).await.expect("start daemon");
        let client = LocalDaemonClient::connect(sock)
            .await
            .expect("connect daemon");
        (daemon, client)
    });

    let rt_handle = rt.handle().clone();
    let client_for_view = Arc::clone(&client);
    let (workspace, cx) = cx.add_window_view(|_window, cx| {
        WorkspaceView::new(
            client_for_view,
            WorkspaceState::default(),
            Some(rt_handle),
            None,
            cx,
        )
    });
    let sidebar = cx.read(|cx| workspace.read(cx).sidebar().clone());
    cx.update(|_window, cx| {
        sidebar.update(cx, |_sb, cx| {
            cx.emit(SidebarEvent::NewWorktreeRequested);
        });
    });

    let created = rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let catalog = client.fetch_catalog().await.expect("fetch catalog");
                if catalog.len() == 1 {
                    return catalog[0].thread_ref.clone();
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("CreateThread must persist new worktree thread")
    });
    assert_eq!(created.environment_id, EnvironmentId::local());

    client.shutdown();
    rt.block_on(daemon.shutdown());
    drop(rt);
}

#[gpui::test]
fn hunk_stage_toggle_reverts_optimistic_state_on_missing_runtime_or_hunk(
    cx: &mut TestAppContext,
) {
    let offline_client = LocalDaemonClient::disconnected(PathBuf::from("/nonexistent/nacsond.sock"));
    let (no_rt_ws, cx) = cx.add_window_view(|_window, cx| {
        WorkspaceView::new(offline_client, WorkspaceState::default(), None, None, cx)
    });
    let no_rt_inspector = cx.read(|cx| no_rt_ws.read(cx).inspector().clone());
    let path = "src/lib.rs".to_owned();
    let header = "@@ -1,1 +1,1 @@".to_owned();
    let patch = format!("--- a/{path}\n+++ b/{path}\n{header}\n-old\n+new\n");

    cx.update(|_window, cx| {
        no_rt_inspector.update(cx, |insp, cx| {
            insp.controller_mut().apply_diff_snapshot(vec![DiffFileEntry {
                path: path.clone(),
                added: 1,
                removed: 1,
                capped: false,
                binary: false,
                byte_len: patch.len() as u64,
                patch: Some(patch),
            }]);
            insp.controller_mut().set_hunk_staged(&path, &header, true);
            cx.emit(InspectorEvent::HunkStageToggled {
                path: path.clone(),
                hunk_header: header.clone(),
                staged: true,
            });
        });
    });
    cx.run_until_parked();

    cx.read(|cx| {
        let insp = no_rt_inspector.read(cx);
        assert!(!insp.controller().is_hunk_staged(&path, &header));
        assert!(insp.controller().notice().is_some());
    });

    cx.executor().allow_parking();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("build tokio runtime");
    let client_with_rt = LocalDaemonClient::disconnected(PathBuf::from("/nonexistent/nacsond.sock"));
    let rt_handle = rt.handle().clone();
    let (with_rt_ws, cx) = cx.add_window_view(|_window, cx| {
        WorkspaceView::new(
            client_with_rt,
            WorkspaceState::default(),
            Some(rt_handle),
            None,
            cx,
        )
    });
    let with_rt_inspector = cx.read(|cx| with_rt_ws.read(cx).inspector().clone());
    let missing_path = "missing.rs".to_owned();

    cx.update(|_window, cx| {
        with_rt_inspector.update(cx, |insp, cx| {
            insp.controller_mut()
                .set_hunk_staged(&missing_path, &header, true);
            cx.emit(InspectorEvent::HunkStageToggled {
                path: missing_path.clone(),
                hunk_header: header.clone(),
                staged: true,
            });
        });
    });
    cx.run_until_parked();

    cx.read(|cx| {
        let insp = with_rt_inspector.read(cx);
        assert!(!insp.controller().is_hunk_staged(&missing_path, &header));
        assert!(insp.controller().notice().is_some());
    });
    drop(rt);
}
