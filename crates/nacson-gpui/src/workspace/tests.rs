use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;

use nacson_proto::{
    DriverKind, EnvironmentId, Etag, GlobalThreadRef, ProjectId, RpcCommand, SeqCursor,
    ShelfBucket, ThreadId, ThreadKind, ThreadKindTag, ThreadSummary, TimelineEventBody,
    TriggerSource,
};
use tokio::time::timeout;

use crate::client::{ClientStreamEvent, LocalDaemonClient};
use crate::inspector::InspectorTab;
use crate::theme::{FontMode, MIN_FONT_PX, OpenCodePlexTheme, ThemePolarity};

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
}
