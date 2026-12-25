use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::time::Duration;

use gpui::WindowId;
use nacson_proto::{
    DiffFileEntry, DriverKind, EnvironmentId, Etag, GlobalThreadRef, ProjectId, RpcCommand,
    SeqCursor, ShelfBucket, ThreadId, ThreadKind, ThreadKindTag, ThreadSummary, TimelineEventBody,
    TriggerSource, WorkerMail,
};
use tokio::time::timeout;

use crate::client::{ClientStreamEvent, LocalDaemonClient};
use crate::inspector::{InspectorController, InspectorTab};
use crate::theme::{FontMode, MIN_FONT_PX, OpenCodePlexTheme, ThemePolarity};
use crate::timeline::{
    ActiveInputField, MentionCandidate, TimelineController, TimelineDraftState, TimelineView,
};

use super::*;

fn sample_thread_ref() -> GlobalThreadRef {
    GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-sample"))
}

fn thread_summary(
    env: &str,
    id: &str,
    title: &str,
    kind: ThreadKindTag,
    project: Option<&str>,
    seq: u64,
) -> ThreadSummary {
    ThreadSummary::new_bounded(
        GlobalThreadRef::new(EnvironmentId::from(env), ThreadId::from(id)),
        title.to_owned(),
        kind,
        project.map(ProjectId::from),
        ShelfBucket::Working,
        false,
        false,
        None,
        None,
        Etag::from_hash_hex("0123456789abcdef"),
        SeqCursor(seq),
    )
}

fn palette_item(id: &str, label: &str, category: &str, keywords: &[&str]) -> CommandPaletteItem {
    CommandPaletteItem {
        id: id.to_owned(),
        label: label.to_owned(),
        category: category.to_owned(),
        shortcut_hint: None,
        keywords: keywords.iter().map(|kw| (*kw).to_owned()).collect(),
        action: PaletteAction::RefreshCatalog,
    }
}

#[tokio::test]
async fn closing_popout_window_keeps_primary_window_subscription_alive() {
    let client = LocalDaemonClient::mock_connected().await;
    let mut reg = PopoutWindowRegistry::new(client.clone());
    let primary_sub = client.subscribe_window();
    let win_id = reg.register_test_popout(sample_thread_ref());
    reg.close_popout(win_id);
    assert!(primary_sub.is_connected());
    assert_eq!(
        WorkspaceState::default().layout,
        WorkspaceLayout::ThreePaneSplit
    );
}

#[tokio::test]
async fn closing_one_popout_keeps_primary_and_sibling_popouts_receiving_live_deltas() {
    let client = LocalDaemonClient::mock_connected().await;
    let thread_ref = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-live"));
    client
        .send_command(
            &EnvironmentId::local(),
            RpcCommand::CreateThread {
                thread_id: thread_ref.thread_id.clone(),
                title: "feat/live-popout".to_owned(),
                kind: ThreadKind::WorktreeAgent {
                    project_id: ProjectId::from("nac-son"),
                    branch: "feat/live-popout".to_owned(),
                    worktree_path: PathBuf::from("/tmp/wt-live"),
                    driver: DriverKind::ClaudeStreamJson {
                        binary: "claude".to_owned(),
                    },
                },
                provenance: None,
                pinned: false,
            },
        )
        .await
        .expect("create thread on mock daemon");

    let mut primary_sub = client.subscribe_window();
    let mut reg = PopoutWindowRegistry::new(client.clone());
    let win_a = reg.register_test_popout(thread_ref.clone());
    let win_b = reg.register_test_popout(thread_ref.clone());

    let mut ids = HashSet::new();
    ids.insert(win_a);
    ids.insert(win_b);
    assert_eq!(ids.len(), 2);
    assert_eq!(reg.active_popout_count(), 2);
    assert_eq!(client.active_subscriber_count(), 3);
    assert_eq!(
        reg.popout_threads(),
        vec![(win_a, thread_ref.clone()), (win_b, thread_ref.clone())]
    );

    assert!(reg.close_popout(win_a));
    assert!(!reg.close_popout(win_a));
    assert_eq!(reg.active_popout_count(), 1);
    assert_eq!(client.active_subscriber_count(), 2);
    assert!(primary_sub.is_connected());

    client
        .send_command(
            &EnvironmentId::local(),
            RpcCommand::AppendPrompt {
                thread_ref: thread_ref.clone(),
                text: "ping after popout close".to_owned(),
                trigger_source: TriggerSource::Operator,
            },
        )
        .await
        .expect("append prompt after closing sibling popout");

    let primary_event = loop {
        let ev = timeout(Duration::from_secs(2), primary_sub.recv_event())
            .await
            .expect("primary timed out waiting for live delta")
            .expect("primary stream closed");
        if let ClientStreamEvent::Delta(delta) = ev
            && matches!(
                &delta.body,
                TimelineEventBody::PromptAppended { text, .. } if text == "ping after popout close"
            )
        {
            break delta;
        }
    };
    assert_eq!(primary_event.thread_ref, thread_ref);

    let sibling_sub = reg
        .subscription_mut(win_b)
        .expect("surviving popout subscription missing");
    assert!(sibling_sub.is_connected());
    let sibling_event = loop {
        let ev = timeout(Duration::from_secs(2), sibling_sub.recv_event())
            .await
            .expect("sibling popout timed out waiting for live delta")
            .expect("sibling popout stream closed");
        if let ClientStreamEvent::Delta(delta) = ev
            && matches!(
                &delta.body,
                TimelineEventBody::PromptAppended { text, .. } if text == "ping after popout close"
            )
        {
            break delta;
        }
    };
    assert_eq!(sibling_event.seq, primary_event.seq);
}

#[test]
fn workspace_state_defaults_and_toggles_preserve_independent_axes() {
    let mut state = WorkspaceState::default();
    assert_eq!(state.layout, WorkspaceLayout::ThreePaneSplit);
    assert_eq!(state.polarity, ThemePolarity::Paper);
    assert_eq!(state.font_mode, FontMode::PlexSeries);
    assert!(!state.palette_open);
    assert!(state.palette_query.is_empty());
    assert_eq!(state.palette_selected, 0);
    assert!(state.selected_thread.is_none());

    assert_eq!(state.toggle_polarity(), ThemePolarity::Charcoal);
    assert_eq!(state.layout, WorkspaceLayout::ThreePaneSplit);
    assert_eq!(state.font_mode, FontMode::PlexSeries);
    assert_eq!(
        state.theme(),
        OpenCodePlexTheme::new(ThemePolarity::Charcoal, FontMode::PlexSeries)
    );

    assert_eq!(state.toggle_font_mode(), FontMode::PurePlexMono);
    assert_eq!(state.polarity, ThemePolarity::Charcoal);
    assert_eq!(state.toggle_layout(), WorkspaceLayout::TwoPaneFocused);
    assert_eq!(state.toggle_layout(), WorkspaceLayout::ThreePaneSplit);

    state.toggle_palette();
    assert!(state.palette_open);
    state.push_palette_char("t");
    state.push_palette_char("h");
    state.push_palette_char("\n");
    assert_eq!(state.palette_query, "th");
    state.pop_palette_char();
    assert_eq!(state.palette_query, "t");
    state.move_palette_selection(1, 3);
    assert_eq!(state.palette_selected, 1);
    state.move_palette_selection(1, 3);
    state.move_palette_selection(1, 3);
    assert_eq!(state.palette_selected, 0);
    state.move_palette_selection(-1, 3);
    assert_eq!(state.palette_selected, 2);
    state.move_palette_selection(1, 0);
    assert_eq!(state.palette_selected, 0);

    let target = sample_thread_ref();
    state.apply_palette_action(&PaletteAction::JumpToThread(target.clone()));
    assert!(!state.palette_open);
    assert!(state.palette_query.is_empty());
    assert_eq!(state.selected_thread, Some(target));

    state.open_palette();
    state.apply_palette_action(&PaletteAction::ToggleThemePolarity);
    assert!(!state.palette_open);
    assert_eq!(state.polarity, ThemePolarity::Paper);

    state.open_palette();
    state.apply_palette_action(&PaletteAction::ToggleFontMode);
    assert_eq!(state.font_mode, FontMode::PlexSeries);

    state.open_palette();
    state.apply_palette_action(&PaletteAction::ToggleWorkspaceLayout);
    assert_eq!(state.layout, WorkspaceLayout::TwoPaneFocused);
}

#[test]
fn filter_palette_returns_all_in_order_for_empty_or_whitespace_query() {
    let items = vec![
        palette_item("a", "Toggle Theme", "Appearance", &["paper", "dark"]),
        palette_item("b", "Refresh Catalog", "Workspace", &["sync"]),
        palette_item("c", "Pop out Thread", "Window", &["window"]),
    ];
    assert_eq!(filter_palette("", &items), vec![0, 1, 2]);
    assert_eq!(filter_palette("   \t ", &items), vec![0, 1, 2]);
}

#[test]
fn filter_palette_ranks_exact_prefix_word_boundary_ahead_of_substring_and_subsequence() {
    let items = vec![
        palette_item("subseq", "Switch Inspector Tab: Hermes", "Inspector", &[]),
        palette_item("substr", "WorkspaceRetheme", "View", &[]),
        palette_item("word", "Toggle Theme Polarity", "View", &[]),
        palette_item("prefix", "Theme Contrast Reset", "View", &[]),
        palette_item("exact", "Theme", "View", &[]),
        palette_item("kw", "Paper / Charcoal", "Appearance", &["theme"]),
    ];

    let ranked = filter_palette("ThEmE", &items);
    let ranked_ids: Vec<&str> = ranked.iter().map(|&idx| items[idx].id.as_str()).collect();
    assert_eq!(
        ranked_ids,
        vec!["exact", "prefix", "word", "kw", "substr", "subseq"]
    );

    let subseq_items = vec![
        palette_item("subseq", "t-o-g-h-e-m-e", "Other", &[]),
        palette_item("substr", "retheme view", "Other", &[]),
    ];
    let subseq_ranked = filter_palette("theme", &subseq_items);
    assert_eq!(subseq_ranked, vec![1, 0]);

    assert!(filter_palette("zzzz-nonexistent", &items).is_empty());

    let multi = filter_palette("inspector hermes", &items);
    assert_eq!(multi, vec![0]);
}

#[test]
fn default_palette_items_include_core_commands_and_catalog_threads() {
    let catalog = vec![
        thread_summary(
            "local",
            "wt-1",
            "Fix sidebar sort",
            ThreadKindTag::WorktreeAgent,
            Some("nac-son"),
            5,
        ),
        thread_summary(
            "zotDebian",
            "bot-poteto",
            "Coordinator room",
            ThreadKindTag::BotSession,
            None,
            9,
        ),
    ];
    let items = default_palette_items(&catalog);

    assert!(
        items
            .iter()
            .any(|i| i.action == PaletteAction::ToggleThemePolarity)
    );
    assert!(
        items
            .iter()
            .any(|i| i.action == PaletteAction::ToggleFontMode)
    );
    assert!(
        items
            .iter()
            .any(|i| i.action == PaletteAction::ToggleWorkspaceLayout)
    );
    assert!(
        items
            .iter()
            .any(|i| i.action == PaletteAction::PopoutActiveThread)
    );
    assert!(
        items
            .iter()
            .any(|i| i.action == PaletteAction::RefreshCatalog)
    );
    for tab in InspectorTab::ALL {
        assert!(
            items
                .iter()
                .any(|i| i.action == PaletteAction::SwitchInspectorTab(tab))
        );
    }

    let remote_hits = filter_palette("zotDebian", &items);
    assert_eq!(remote_hits.len(), 1);
    assert_eq!(
        items[remote_hits[0]].action,
        PaletteAction::JumpToThread(GlobalThreadRef::new(
            EnvironmentId::from("zotDebian"),
            ThreadId::from("bot-poteto"),
        ))
    );
}

#[test]
fn classify_workspace_key_handles_ctrl_k_cmd_k_and_palette_navigation() {
    assert_eq!(
        classify_workspace_key(false, "k", Some("k"), true, false, false),
        WorkspaceKeyAction::TogglePalette
    );
    assert_eq!(
        classify_workspace_key(true, "K", None, false, true, false),
        WorkspaceKeyAction::TogglePalette
    );
    assert_eq!(
        classify_workspace_key(false, "k", Some("k"), true, false, true),
        WorkspaceKeyAction::Ignore
    );
    assert_eq!(
        classify_workspace_key(false, "escape", None, false, false, false),
        WorkspaceKeyAction::Ignore
    );
    assert_eq!(
        classify_workspace_key(false, "a", Some("a"), false, false, false),
        WorkspaceKeyAction::Ignore
    );

    assert_eq!(
        classify_workspace_key(true, "escape", None, false, false, false),
        WorkspaceKeyAction::ClosePalette
    );
    assert_eq!(
        classify_workspace_key(true, "up", None, false, false, false),
        WorkspaceKeyAction::PaletteMove(-1)
    );
    assert_eq!(
        classify_workspace_key(true, "down", None, false, false, false),
        WorkspaceKeyAction::PaletteMove(1)
    );
    assert_eq!(
        classify_workspace_key(true, "enter", None, false, false, false),
        WorkspaceKeyAction::PaletteExecute
    );
    assert_eq!(
        classify_workspace_key(true, "backspace", None, false, false, false),
        WorkspaceKeyAction::PaletteBackspace
    );
    assert_eq!(
        classify_workspace_key(true, "p", Some("p"), false, false, false),
        WorkspaceKeyAction::PaletteChar("p".to_owned())
    );
    assert_eq!(
        classify_workspace_key(true, "c", Some("c"), true, false, false),
        WorkspaceKeyAction::Ignore
    );
}

#[test]
fn cli_args_parse_defaults_flags_help_version_and_reject_unknown() {
    let default_action =
        parse_cli_args(std::iter::empty::<&str>()).expect("empty args should succeed");
    let CliAction::Run(cfg) = default_action else {
        panic!("expected CliAction::Run");
    };
    assert_eq!(cfg.layout, WorkspaceLayout::ThreePaneSplit);
    assert_eq!(cfg.polarity, ThemePolarity::Paper);
    assert_eq!(cfg.font_mode, FontMode::PlexSeries);
    assert!(cfg.socket_path.ends_with("nacson/nacsond.sock"));

    let configured = parse_cli_args([
        "--socket-path",
        "/tmp/custom.sock",
        "--two-pane",
        "--dark",
        "--pure-mono",
    ])
    .expect("valid flags should parse");
    let CliAction::Run(cfg) = configured else {
        panic!("expected CliAction::Run");
    };
    assert_eq!(cfg.socket_path, PathBuf::from("/tmp/custom.sock"));
    assert_eq!(cfg.layout, WorkspaceLayout::TwoPaneFocused);
    assert_eq!(cfg.polarity, ThemePolarity::Charcoal);
    assert_eq!(cfg.font_mode, FontMode::PurePlexMono);

    let eq_cfg = parse_cli_args(["--socket-path=/tmp/eq.sock", "--charcoal"])
        .expect("equals syntax should parse");
    let CliAction::Run(cfg) = eq_cfg else {
        panic!("expected CliAction::Run");
    };
    assert_eq!(cfg.socket_path, PathBuf::from("/tmp/eq.sock"));
    assert_eq!(cfg.polarity, ThemePolarity::Charcoal);

    assert_eq!(parse_cli_args(["--help"]), Ok(CliAction::Help));
    assert_eq!(parse_cli_args(["-h"]), Ok(CliAction::Help));
    assert_eq!(parse_cli_args(["--version"]), Ok(CliAction::Version));
    assert_eq!(parse_cli_args(["-V"]), Ok(CliAction::Version));

    assert!(parse_cli_args(["--socket-path"]).is_err());
    assert!(parse_cli_args(["--socket-path="]).is_err());
    assert!(parse_cli_args(["--bogus-flag"]).is_err());
    assert!(parse_cli_args(["extra-positional"]).is_err());

    assert_eq!(
        default_socket_path_from_env(Some("/xdg/state"), Some("/home/u")),
        PathBuf::from("/xdg/state/nacson/nacsond.sock")
    );
    assert_eq!(
        default_socket_path_from_env(Some(""), Some("/home/u")),
        PathBuf::from("/home/u/.local/state/nacson/nacsond.sock")
    );
    assert_eq!(
        default_socket_path_from_env(None, Some("/home/u")),
        PathBuf::from("/home/u/.local/state/nacson/nacsond.sock")
    );
}

#[test]
fn workspace_chrome_enforces_12px_font_floor_and_version_text() {
    const {
        assert!(WORKSPACE_BAR_FONT_PX >= MIN_FONT_PX);
        assert!(PALETTE_TITLE_FONT_PX >= MIN_FONT_PX);
        assert!(PALETTE_META_FONT_PX >= MIN_FONT_PX);
    }
    assert!(format_cli_version().contains("nacson"));
    assert!(format_cli_help().contains("--socket-path"));
    assert!(format_cli_help().contains("--two-pane"));
    assert!(format_cli_help().contains("--features wayland,x11"));
}

#[tokio::test]
async fn switching_threads_isolates_and_restores_drafts_and_mentions() {
    let client = LocalDaemonClient::mock_connected().await;
    let thread_a = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-a"));
    let thread_b = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-b"));
    let mut timeline = TimelineView::new(
        OpenCodePlexTheme::default(),
        TimelineController::new(client, thread_a.clone(), default_driver()),
    );
    let mention = MentionCandidate {
        handle: "@wt-ref".to_owned(),
        thread_ref: GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-ref")),
        title: "Reference thread".to_owned(),
        kind: ThreadKindTag::WorktreeAgent,
        project_id: Some(ProjectId::from("nac-son")),
        diff_stats: Some((4, 1)),
        active_pr_url: None,
    };

    timeline.set_composer_text("draft for thread A @wt-ref".to_owned());
    timeline.attach_mention(mention.clone());
    timeline.set_commit_draft("wip: thread A".to_owned());
    timeline.set_pr_title_draft("Thread A PR".to_owned());
    timeline.set_active_input(ActiveInputField::CommitMessage);

    let mut drafts: HashMap<GlobalThreadRef, TimelineDraftState> = HashMap::new();
    switch_thread_draft(&mut drafts, Some(&thread_a), &thread_b, &mut timeline);

    assert_eq!(timeline.composer_text(), "");
    assert!(timeline.attached_mentions().is_empty());
    assert_eq!(timeline.commit_draft(), "");
    assert_eq!(timeline.pr_title_draft(), "");
    assert_eq!(timeline.active_input(), ActiveInputField::Composer);
    assert_eq!(timeline.selected_mention_idx(), 0);
    assert!(drafts.contains_key(&thread_a));

    switch_thread_draft(&mut drafts, Some(&thread_b), &thread_a, &mut timeline);

    assert!(!drafts.contains_key(&thread_b));
    assert_eq!(timeline.composer_text(), "draft for thread A @wt-ref");
    assert_eq!(timeline.attached_mentions(), std::slice::from_ref(&mention));
    assert_eq!(timeline.commit_draft(), "wip: thread A");
    assert_eq!(timeline.pr_title_draft(), "Thread A PR");
    assert_eq!(timeline.active_input(), ActiveInputField::CommitMessage);
}

#[test]
fn delta_affects_catalog_summary_throttles_body_only_deltas() {
    let thread_ref = sample_thread_ref();
    let driver = default_driver();

    let non_catalog_events = [
        TimelineEventBody::AssistantDelta {
            text: "token".to_owned(),
        },
        TimelineEventBody::TokenUsageRecorded { tokens_used: 42 },
        TimelineEventBody::DriverSwitched {
            driver: driver.clone(),
        },
        TimelineEventBody::PullRequestLinked {
            pr_url: "https://example.invalid/pr/1".to_owned(),
        },
    ];
    for body in &non_catalog_events {
        assert!(
            !delta_affects_catalog_summary(body),
            "expected no catalog refresh for {body:?}"
        );
    }

    let catalog_events = [
        TimelineEventBody::ThreadCreated {
            title: "t".to_owned(),
            kind: ThreadKind::WorktreeAgent {
                project_id: ProjectId::from("nac-son"),
                branch: "main".to_owned(),
                worktree_path: PathBuf::from("/tmp/wt"),
                driver,
            },
            provenance: None,
        },
        TimelineEventBody::PromptAppended {
            text: "hi".to_owned(),
            trigger_source: TriggerSource::Operator,
        },
        TimelineEventBody::ActiveRunChanged { run_id: None },
        TimelineEventBody::GateRequested {
            gate_id: "g1".to_owned(),
            question: "approve?".to_owned(),
        },
        TimelineEventBody::GateResolved {
            gate_id: "g1".to_owned(),
            approved: true,
            answer: None,
        },
        TimelineEventBody::WorkerMailReceived {
            mail: WorkerMail::WorkerDone {
                child: thread_ref.clone(),
                diff_added: 1,
                diff_removed: 0,
                summary: "done".to_owned(),
            },
        },
        TimelineEventBody::ThreadRotated {
            successor: thread_ref,
        },
        TimelineEventBody::BucketChanged {
            bucket: ShelfBucket::Working,
        },
        TimelineEventBody::PinnedChanged { pinned: true },
        TimelineEventBody::SnoozedChanged { snoozed: false },
        TimelineEventBody::Settled,
    ];
    for body in &catalog_events {
        assert!(
            delta_affects_catalog_summary(body),
            "expected catalog refresh for {body:?}"
        );
    }
}

#[test]
fn request_generation_rejects_stale_out_of_order_responses() {
    let mut tracker = RequestGeneration::new();
    let first = tracker.advance();
    assert!(tracker.is_current(first));
    let second = tracker.advance();
    assert!(!tracker.is_current(first));
    assert!(tracker.is_current(second));
}

#[tokio::test]
async fn expanded_file_patch_survives_unchanged_capped_diff_snapshot_refresh() {
    let client = LocalDaemonClient::mock_connected().await;
    let mut ctrl = InspectorController::new(client, sample_thread_ref());
    let expanded_patch = "\
@@ -1,1 +1,2 @@
 fn a() {}
+fn b() {}
";
    let capped_entry = DiffFileEntry {
        path: "src/large.rs".to_owned(),
        added: 1,
        removed: 0,
        capped: true,
        binary: false,
        byte_len: expanded_patch.len() as u64,
        patch: None,
    };

    ctrl.apply_diff_snapshot(vec![capped_entry.clone()]);
    assert!(ctrl.files()[0].entry.capped);

    ctrl.apply_expanded_file_patch("src/large.rs", expanded_patch.to_owned())
        .expect("expand should update loaded file in place");
    assert!(!ctrl.files()[0].entry.capped);
    assert_eq!(ctrl.files()[0].entry.patch.as_deref(), Some(expanded_patch));
    assert!(ctrl.toggle_hunk_staged("src/large.rs", "@@ -1,1 +1,2 @@"));

    ctrl.apply_diff_snapshot(vec![capped_entry]);
    assert!(!ctrl.files()[0].entry.capped);
    assert_eq!(ctrl.files()[0].entry.patch.as_deref(), Some(expanded_patch));
    assert!(ctrl.files()[0].reused_from_previous);
    assert!(ctrl.is_hunk_staged("src/large.rs", "@@ -1,1 +1,2 @@"));

    let changed_entry = DiffFileEntry {
        path: "src/large.rs".to_owned(),
        added: 2,
        removed: 0,
        capped: true,
        binary: false,
        byte_len: (expanded_patch.len() as u64) + 16,
        patch: None,
    };
    ctrl.apply_diff_snapshot(vec![changed_entry]);
    assert!(ctrl.files()[0].entry.capped);
    assert!(ctrl.files()[0].entry.patch.is_none());
}

#[tokio::test]
async fn popout_registry_handles_close_by_window_id_pre_attach_close_and_open_failure() {
    let client = LocalDaemonClient::mock_connected().await;
    let mut reg = PopoutWindowRegistry::new(client);
    let thread_ref = sample_thread_ref();

    let normal_id = reg.register_pending_popout(thread_ref.clone());
    let normal_wid = WindowId::from(101);
    assert!(reg.attach_window_id(normal_id, normal_wid, true));
    assert_eq!(reg.active_popout_count(), 1);
    assert_eq!(reg.close_by_window_id(normal_wid), Some(normal_id));
    assert_eq!(reg.active_popout_count(), 0);

    let early_id = reg.register_pending_popout(thread_ref.clone());
    let early_wid = WindowId::from(202);
    assert_eq!(reg.close_by_window_id(early_wid), None);
    assert!(!reg.attach_window_id(early_id, early_wid, true));
    assert_eq!(reg.active_popout_count(), 0);

    let gone_id = reg.register_pending_popout(thread_ref.clone());
    let gone_wid = WindowId::from(303);
    assert!(!reg.attach_window_id(gone_id, gone_wid, false));
    assert_eq!(reg.active_popout_count(), 0);

    let failed_id = reg.register_pending_popout(thread_ref);
    assert_eq!(reg.active_popout_count(), 1);
    assert!(reg.fail_open_popout(failed_id));
    assert_eq!(reg.active_popout_count(), 0);
}

#[test]
fn linux_backend_warning_emits_guidance_only_when_both_backends_missing() {
    let msg = linux_backend_warning(true, false, false)
        .expect("linux build without wayland/x11 should warn");
    assert!(msg.contains("--features wayland,x11"));
    assert_eq!(linux_backend_warning(true, true, false), None);
    assert_eq!(linux_backend_warning(true, false, true), None);
    assert_eq!(linux_backend_warning(true, true, true), None);
    assert_eq!(linux_backend_warning(false, false, false), None);
}

#[tokio::test]
async fn apply_action_outcome_clears_mentions_without_clearing_vcs_drafts() {
    let client = LocalDaemonClient::mock_connected().await;
    let thread_ref = sample_thread_ref();
    let ctrl = TimelineController::new(client, thread_ref.clone(), default_driver());
    let mut tl = TimelineView::new(OpenCodePlexTheme::default(), ctrl);
    tl.set_composer_text("Check @wt-sample".to_owned());
    tl.attach_mention(MentionCandidate {
        handle: "@wt-sample".to_owned(),
        thread_ref: thread_ref.clone(),
        title: "sample".to_owned(),
        kind: ThreadKindTag::WorktreeAgent,
        project_id: Some(ProjectId::from("nac-son")),
        diff_stats: None,
        active_pr_url: None,
    });
    tl.set_commit_draft("keep commit".to_owned());
    tl.set_pr_title_draft("keep pr".to_owned());

    let outcome = super::actions::ActionOutcome {
        thread_ref,
        succeeded: true,
        clear_composer: true,
        clear_commit: false,
        clear_pr_title: false,
        pr_url: None,
        notice: None,
    };
    super::actions::apply_action_outcome(&mut tl, None, outcome);
    assert!(tl.composer_text().is_empty());
    assert!(tl.attached_mentions().is_empty());
    assert_eq!(tl.selected_mention_idx(), 0);
    assert_eq!(tl.commit_draft(), "keep commit");
    assert_eq!(tl.pr_title_draft(), "keep pr");
}

#[tokio::test]
async fn apply_action_outcome_clears_stashed_draft_after_thread_switch_and_prunes_empty() {
    let client = LocalDaemonClient::mock_connected().await;
    let thread_a = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-a"));
    let thread_b = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-b"));
    let ctrl_b = TimelineController::new(client, thread_b, default_driver());
    let mut tl = TimelineView::new(OpenCodePlexTheme::default(), ctrl_b);
    tl.set_composer_text("active b draft".to_owned());

    let mut drafts = HashMap::new();
    drafts.insert(
        thread_a.clone(),
        TimelineDraftState {
            active_input: ActiveInputField::Composer,
            composer_text: "sent from a".to_owned(),
            attached_mentions: vec![MentionCandidate {
                handle: "@wt-a".to_owned(),
                thread_ref: thread_a.clone(),
                title: "A".to_owned(),
                kind: ThreadKindTag::WorktreeAgent,
                project_id: None,
                diff_stats: None,
                active_pr_url: None,
            }],
            selected_mention_idx: 2,
            mention_popup_dismissed: true,
            commit_draft: "commit a".to_owned(),
            pr_title_draft: "pr a".to_owned(),
        },
    );

    let prompt_outcome = super::actions::ActionOutcome {
        thread_ref: thread_a.clone(),
        succeeded: true,
        clear_composer: true,
        clear_commit: false,
        clear_pr_title: false,
        pr_url: None,
        notice: None,
    };
    assert!(super::actions::apply_action_outcome(&mut tl, Some(&mut drafts), prompt_outcome).is_none());
    let remaining = drafts.get(&thread_a).expect("vcs drafts still present");
    assert!(remaining.composer_text.is_empty());
    assert!(remaining.attached_mentions.is_empty());
    assert_eq!(remaining.selected_mention_idx, 0);
    assert!(!remaining.mention_popup_dismissed);
    assert_eq!(remaining.commit_draft, "commit a");
    assert_eq!(remaining.pr_title_draft, "pr a");
    assert_eq!(tl.composer_text(), "active b draft");

    let vcs_outcome = super::actions::ActionOutcome {
        thread_ref: thread_a.clone(),
        succeeded: true,
        clear_composer: false,
        clear_commit: true,
        clear_pr_title: true,
        pr_url: None,
        notice: None,
    };
    super::actions::apply_action_outcome(&mut tl, Some(&mut drafts), vcs_outcome);
    assert!(!drafts.contains_key(&thread_a));
}
