use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;

use nacson_daemon::{DaemonConfig, DaemonHandle};
use nacson_proto::{
    DEFAULT_HANDOFF_AT_TOKENS, DispatchId, DriverKind, EnvironmentId, Etag, GlobalThreadRef,
    ProjectId, Provenance, RpcCommand, RpcError, RpcResponse, RunId, SeqCursor, ShelfBucket,
    ThreadId, ThreadKind, ThreadKindTag, ThreadSummary, TimelineEvent, TimelineEventBody,
    TimelinePage, TriggerSource, WorkerMail,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixListener;

use crate::client::LocalDaemonClient;
use crate::theme::{
    CHARCOAL_INK, DARK_CANVAS, FontMode, HAIRLINE_PX, MIN_FONT_PX, OpenCodePlexTheme,
    PAPER_CANVAS, RADIUS_PX, ThemePolarity,
};

use super::*;

struct SummaryFixture<'a> {
    env: &'a str,
    id: &'a str,
    title: &'a str,
    kind: ThreadKindTag,
    project: Option<&'a str>,
    bucket: ShelfBucket,
    diff_stats: Option<(u32, u32)>,
    last_seq: u64,
}

impl<'a> SummaryFixture<'a> {
    fn new(
        env: &'a str,
        id: &'a str,
        title: &'a str,
        kind: ThreadKindTag,
        bucket: ShelfBucket,
        last_seq: u64,
    ) -> Self {
        Self {
            env,
            id,
            title,
            kind,
            project: None,
            bucket,
            diff_stats: None,
            last_seq,
        }
    }

    fn project(mut self, project: &'a str) -> Self {
        self.project = Some(project);
        self
    }

    fn diff_stats(mut self, added: u32, removed: u32) -> Self {
        self.diff_stats = Some((added, removed));
        self
    }

    fn build(self) -> ThreadSummary {
        ThreadSummary::new_bounded(
            GlobalThreadRef::new(EnvironmentId::from(self.env), ThreadId::from(self.id)),
            self.title.to_owned(),
            self.kind,
            self.project.map(ProjectId::from),
            self.bucket,
            false,
            false,
            None,
            self.diff_stats,
            Etag::from_hash_hex(&format!("etag-{}", self.last_seq)),
            SeqCursor(self.last_seq),
        )
    }
}

fn sample_multi_host_summaries() -> Vec<ThreadSummary> {
    vec![
        SummaryFixture::new(
            "local",
            "bot-poteto",
            "poteto",
            ThreadKindTag::BotSession,
            ShelfBucket::Pinned,
            50,
        )
        .project("nac-son")
        .build(),
        SummaryFixture::new(
            "zotDebian",
            "th-ssh-lock",
            "feat/ssh-launch-lock",
            ThreadKindTag::WorktreeAgent,
            ShelfBucket::ActiveNeedsAttention,
            40,
        )
        .project("infra")
        .diff_stats(42, 7)
        .build(),
        SummaryFixture::new(
            "alpha-box",
            "room-ops",
            "Ops SSH Room",
            ThreadKindTag::BotGroupRoom,
            ShelfBucket::Working,
            30,
        )
        .project("infra")
        .build(),
        SummaryFixture::new(
            "zotDebian",
            "th-docs",
            "SSH notes cleanup",
            ThreadKindTag::WorktreeAgent,
            ShelfBucket::Settled,
            20,
        )
        .project("docs")
        .diff_stats(10, 2)
        .build(),
        SummaryFixture::new(
            "local",
            "th-theme",
            "feat/plex-tokens",
            ThreadKindTag::WorktreeAgent,
            ShelfBucket::Settled,
            10,
        )
        .project("nac-son")
        .diff_stats(88, 3)
        .build(),
    ]
}

fn init_temp_git_worktree(dir: &tempfile::TempDir) -> PathBuf {
    let wt_path = dir.path().join("wt");
    std::fs::create_dir_all(&wt_path).unwrap();
    for args in [
        ["init", "-b", "feat/commit-test"].as_slice(),
        ["config", "user.email", "test@example.com"].as_slice(),
        ["config", "user.name", "Test User"].as_slice(),
    ] {
        let status = Command::new("git")
            .current_dir(&wt_path)
            .args(args)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    }
    std::fs::write(wt_path.join("hello.txt"), "hello world\n").unwrap();
    wt_path
}

async fn spawn_offline_daemon_socket(
    offline_env: EnvironmentId,
) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("offline.sock");
    let listener = UnixListener::bind(&sock_path).unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let env_for_conn = offline_env.clone();
            tokio::spawn(async move {
                let mut len_buf = [0u8; 4];
                if stream.read_exact(&mut len_buf).await.is_err() {
                    return;
                }
                let len = u32::from_be_bytes(len_buf) as usize;
                let mut body = vec![0u8; len];
                if stream.read_exact(&mut body).await.is_err() {
                    return;
                }
                let Ok(cmd) = postcard::from_bytes::<RpcCommand>(&body) else {
                    return;
                };
                let resp = match cmd {
                    RpcCommand::SubscribeDeltas { .. } => {
                        RpcResponse::Deltas { events: Vec::new() }
                    }
                    _ => RpcResponse::Error(RpcError::EnvironmentOffline {
                        environment_id: env_for_conn,
                    }),
                };
                let out = postcard::to_allocvec(&resp).unwrap();
                let out_len = u32::try_from(out.len()).unwrap().to_be_bytes();
                let _ = stream.write_all(&out_len).await;
                let _ = stream.write_all(&out).await;
                let _ = stream.flush().await;
                if matches!(cmd, RpcCommand::SubscribeDeltas { .. }) {
                    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                }
            });
        }
    });
    (dir, sock_path)
}

#[tokio::test]
async fn offline_ssh_write_surfaces_immediate_notice_and_reverts_optimistic_driver_change() {
    let mut ctrl = TimelineController::new_with_offline_host(
        "zotDebian",
        DriverKind::CodexAppServer {
            binary: "codex".into(),
        },
    );
    let err = ctrl
        .submit_action(UserThreadAction::SwitchDriver(DriverKind::Acp {
            binary: "opencode".into(),
            args: vec!["acp".into()],
        }))
        .await
        .unwrap_err();
    assert!(err.message.contains("zotDebian"));
    assert_eq!(
        err.offline_environment,
        Some(EnvironmentId::from("zotDebian"))
    );
    assert_eq!(ctrl.active_notice(), Some(&err));
    assert!(matches!(
        ctrl.current_driver(),
        DriverKind::CodexAppServer { .. }
    ));
}

#[test]
fn at_query_resolves_both_bots_and_worktree_threads_across_servers() {
    let summaries = sample_multi_host_summaries();
    let hits = resolve_at_query("ssh", &summaries);
    assert_eq!(hits[0].handle, "@feat/ssh-launch-lock");
    assert_eq!(
        hits[0].thread_ref.environment_id,
        EnvironmentId::from("zotDebian")
    );
    assert!(hits.iter().any(|h| h.kind == ThreadKindTag::BotGroupRoom));

    let with_at = resolve_at_query("@pot", &summaries);
    assert_eq!(with_at.len(), 1);
    assert_eq!(with_at[0].handle, "@poteto");
    assert_eq!(with_at[0].kind, ThreadKindTag::BotSession);
    assert_eq!(with_at[0].thread_ref.environment_id, EnvironmentId::local());

    let all = resolve_at_query("", &summaries);
    assert_eq!(all.len(), summaries.len());
}

#[test]
fn resolve_at_query_with_prs_hydrates_active_pr_url_into_candidates_and_copy_ref() {
    let summaries = sample_multi_host_summaries();
    let target = GlobalThreadRef::new(EnvironmentId::from("zotDebian"), ThreadId::from("th-ssh-lock"));
    let mut pr_urls = HashMap::new();
    pr_urls.insert(target, "https://github.com/org/repo/pull/88".to_owned());

    let hits = resolve_at_query_with_prs("ssh", &summaries, &pr_urls);
    assert_eq!(
        hits[0].active_pr_url.as_deref(),
        Some("https://github.com/org/repo/pull/88")
    );
    assert_eq!(
        copy_thread_reference(&hits[0]),
        "https://github.com/org/repo/pull/88"
    );
}

#[test]
fn extract_and_apply_mention_selection_replace_trailing_at_query_cleanly() {
    assert_eq!(extract_active_at_query("@ssh"), Some("ssh"));
    assert_eq!(extract_active_at_query("check @feat/ssh"), Some("feat/ssh"));
    assert_eq!(extract_active_at_query("ping @"), Some(""));
    assert_eq!(extract_active_at_query("user@example.com"), None);
    assert_eq!(extract_active_at_query("hello world"), None);
    assert_eq!(extract_active_at_query("done @poteto "), None);

    let replaced = apply_mention_selection("review @ssh", "@feat/ssh-launch-lock");
    assert_eq!(replaced, "review @feat/ssh-launch-lock ");
    assert_eq!(extract_active_at_query(&replaced), None);

    let bare = apply_mention_selection("@pot", "@poteto");
    assert_eq!(bare, "@poteto ");
    assert_eq!(extract_active_at_query(&bare), None);
}

#[test]
fn context_chip_serializes_version_1_source_environment_and_records_envelope() {
    let hits = resolve_at_query("ssh", &sample_multi_host_summaries());
    let chip = hits[0]
        .clone()
        .with_active_pr_url(Some("https://github.com/org/repo/pull/42".into()));
    let payload = ThreadReferencePayload::from_candidate(&chip);
    let value = payload.to_json_value();

    assert_eq!(value["version"], 1);
    assert_eq!(value["source"]["environment_id"], "zotDebian");
    assert_eq!(value["records"].as_array().map(Vec::len), Some(1));
    let rec = &value["records"][0];
    assert_eq!(rec["handle"], "@feat/ssh-launch-lock");
    assert_eq!(rec["thread_id"], "th-ssh-lock");
    assert_eq!(rec["title"], "feat/ssh-launch-lock");
    assert_eq!(rec["diff_stats"], serde_json::json!([42, 7]));
    assert_eq!(rec["pr_url"], "https://github.com/org/repo/pull/42");

    let roundtrip: ThreadReferencePayload = serde_json::from_value(value).unwrap();
    assert_eq!(roundtrip, payload);

    let grouped = ThreadReferencePayload::group_by_environment(&[
        hits[0].clone(),
        resolve_at_query("poteto", &sample_multi_host_summaries())[0].clone(),
    ]);
    assert_eq!(grouped.len(), 2);
    assert_eq!(grouped[0].source.environment_id, EnvironmentId::from("local"));
    assert_eq!(
        grouped[1].source.environment_id,
        EnvironmentId::from("zotDebian")
    );
}

#[test]
fn copy_reference_prefers_active_pr_url_and_falls_back_to_handle_and_env_ref() {
    let hits = resolve_at_query("ssh", &sample_multi_host_summaries());
    let without_pr = hits[0].clone();
    assert_eq!(
        copy_thread_reference(&without_pr),
        "@feat/ssh-launch-lock (zotDebian:th-ssh-lock)"
    );

    let with_blank_pr = hits[0].clone().with_active_pr_url(Some("   ".into()));
    assert_eq!(
        copy_thread_reference(&with_blank_pr),
        "@feat/ssh-launch-lock (zotDebian:th-ssh-lock)"
    );

    let with_pr = hits[0]
        .clone()
        .with_active_pr_url(Some("  https://github.com/org/repo/pull/77  ".into()));
    assert_eq!(
        copy_thread_reference(&with_pr),
        "https://github.com/org/repo/pull/77"
    );
}

#[test]
fn parse_composer_input_supports_approve_deny_stop_status_and_prompts() {
    assert_eq!(
        parse_composer_input("/approve"),
        ComposerCommand::Approve {
            gate_id: None,
            answer: None,
        }
    );
    assert_eq!(
        parse_composer_input("/approve gate-9 ship it"),
        ComposerCommand::Approve {
            gate_id: Some("gate-9".into()),
            answer: Some("ship it".into()),
        }
    );
    assert_eq!(
        parse_composer_input("/deny gate-3 needs test"),
        ComposerCommand::Deny {
            gate_id: Some("gate-3".into()),
            reason: Some("needs test".into()),
        }
    );
    assert_eq!(parse_composer_input("  /stop  "), ComposerCommand::Stop);
    assert_eq!(parse_composer_input("/status"), ComposerCommand::Status);
    assert_eq!(
        parse_composer_input("follow up with @poteto"),
        ComposerCommand::Prompt("follow up with @poteto".into())
    );
}

#[test]
fn backward_pagination_and_out_of_order_events_preserve_highest_seq_state() {
    let mut ctrl = TimelineController::new_with_offline_host(
        "local",
        DriverKind::ClaudeStreamJson {
            binary: "claude".into(),
        },
    );
    let tr = ctrl.thread_ref().clone();
    let newest_page = TimelinePage {
        thread_ref: tr.clone(),
        events: vec![
            TimelineEvent {
                seq: SeqCursor(4),
                thread_ref: tr.clone(),
                timestamp_ms: 4,
                body: TimelineEventBody::DriverSwitched {
                    driver: DriverKind::Acp {
                        binary: "/opt/custom-opencode".into(),
                        args: vec!["acp".into(), "--strict".into()],
                    },
                },
            },
            TimelineEvent {
                seq: SeqCursor(5),
                thread_ref: tr.clone(),
                timestamp_ms: 5,
                body: TimelineEventBody::TokenUsageRecorded { tokens_used: 95_000 },
            },
            TimelineEvent {
                seq: SeqCursor(6),
                thread_ref: tr.clone(),
                timestamp_ms: 6,
                body: TimelineEventBody::GateResolved {
                    gate_id: "g-1".into(),
                    approved: true,
                    answer: Some("ship".into()),
                },
            },
            TimelineEvent {
                seq: SeqCursor(7),
                thread_ref: tr.clone(),
                timestamp_ms: 7,
                body: TimelineEventBody::PullRequestLinked {
                    pr_url: "https://github.com/org/repo/pull/99".into(),
                },
            },
        ],
        next_before_seq: Some(SeqCursor(4)),
        history_etag: Etag::from_hash_hex("page-new"),
    };
    let older_page = TimelinePage {
        thread_ref: tr.clone(),
        events: vec![
            TimelineEvent {
                seq: SeqCursor(1),
                thread_ref: tr.clone(),
                timestamp_ms: 1,
                body: TimelineEventBody::ThreadCreated {
                    title: "bot-main".into(),
                    kind: ThreadKind::BotSession {
                        profile: "poteto".into(),
                        driver: DriverKind::CodexAppServer {
                            binary: "/opt/custom-codex".into(),
                        },
                        tokens_used: 1_000,
                        handoff_at_tokens: DEFAULT_HANDOFF_AT_TOKENS,
                    },
                    provenance: None,
                },
            },
            TimelineEvent {
                seq: SeqCursor(2),
                thread_ref: tr.clone(),
                timestamp_ms: 2,
                body: TimelineEventBody::GateRequested {
                    gate_id: "g-1".into(),
                    question: "Proceed?".into(),
                },
            },
            TimelineEvent {
                seq: SeqCursor(3),
                thread_ref: tr.clone(),
                timestamp_ms: 3,
                body: TimelineEventBody::PinnedChanged { pinned: true },
            },
        ],
        next_before_seq: None,
        history_etag: Etag::from_hash_hex("page-old"),
    };

    ctrl.apply_page(&newest_page);
    ctrl.apply_page(&older_page);

    assert_eq!(ctrl.title(), "bot-main");
    assert_eq!(
        ctrl.current_driver(),
        &DriverKind::Acp {
            binary: "/opt/custom-opencode".into(),
            args: vec!["acp".into(), "--strict".into()],
        }
    );
    assert_eq!(
        ctrl.driver_for_family(DriverFamily::Codex),
        DriverKind::CodexAppServer {
            binary: "/opt/custom-codex".into(),
        }
    );
    assert_eq!(
        ctrl.token_progress(),
        Some((95_000, DEFAULT_HANDOFF_AT_TOKENS))
    );
    assert!(ctrl.is_pinned());
    assert!(ctrl.pending_gate_ids().is_empty());
    assert_eq!(
        ctrl.gate_resolution("g-1").map(|g| g.approved),
        Some(true)
    );
    assert_eq!(
        ctrl.active_pr_url(),
        Some("https://github.com/org/repo/pull/99")
    );
    let seqs: Vec<u64> = ctrl.events().iter().map(|e| e.seq.0).collect();
    assert_eq!(seqs, vec![1, 2, 3, 4, 5, 6, 7]);
}

#[test]
fn driver_picker_hides_on_group_room_and_preserves_custom_binary_and_args() {
    let custom_acp = DriverKind::Acp {
        binary: "/usr/local/bin/opencode-nightly".into(),
        args: vec!["acp".into(), "--log-level=debug".into()],
    };
    let custom_claude = DriverKind::ClaudeStreamJson {
        binary: "/usr/local/bin/claude-custom".into(),
    };
    let mut ctrl = TimelineController::new_with_offline_host("local", custom_claude.clone());
    ctrl.apply_event(TimelineEvent {
        seq: SeqCursor(1),
        thread_ref: ctrl.thread_ref().clone(),
        timestamp_ms: 1,
        body: TimelineEventBody::DriverSwitched {
            driver: custom_acp.clone(),
        },
    });
    assert_eq!(ctrl.driver_for_family(DriverFamily::Acp), custom_acp);
    assert_eq!(ctrl.driver_for_family(DriverFamily::Claude), custom_claude);

    let wt_view = TimelineView::new(OpenCodePlexTheme::default(), ctrl);
    assert!(wt_view.shows_driver_picker());

    let mut room_ctrl = TimelineController::new_with_offline_host("local", custom_claude);
    room_ctrl.set_thread_kind(ThreadKind::BotGroupRoom {
        participants: vec!["poteto".into(), "reviewer".into()],
        lead_bot: "poteto".into(),
        max_bot_turns: 4,
    });
    let room_view = TimelineView::new(OpenCodePlexTheme::default(), room_ctrl);
    assert!(!room_view.shows_driver_picker());
}

#[test]
fn view_key_input_edits_drafts_navigates_and_accepts_mentions_and_submits() {
    let summaries = sample_multi_host_summaries();
    let target = GlobalThreadRef::new(EnvironmentId::from("zotDebian"), ThreadId::from("th-ssh-lock"));
    let mut pr_urls = HashMap::new();
    pr_urls.insert(target, "https://github.com/org/repo/pull/12".to_owned());

    let ctrl = TimelineController::new_with_offline_host(
        "local",
        DriverKind::ClaudeStreamJson {
            binary: "claude".into(),
        },
    );
    let mut view = TimelineView::new(OpenCodePlexTheme::default(), ctrl)
        .with_catalog(summaries)
        .with_pr_urls(pr_urls);

    for ch in ["@", "s", "s", "h"] {
        assert!(view.handle_key_input(ch, Some(ch)).is_none());
    }
    let candidates = view.visible_mention_candidates();
    assert!(candidates.len() >= 2);
    assert_eq!(view.selected_mention_idx(), 0);
    assert!(view.handle_key_input("down", None).is_none());
    assert_eq!(view.selected_mention_idx(), 1);
    assert!(view.handle_key_input("up", None).is_none());
    assert_eq!(view.selected_mention_idx(), 0);

    let selected = view.handle_key_input("tab", None).unwrap();
    assert!(matches!(
        selected,
        TimelineViewEvent::MentionSelected(ref cand)
            if cand.handle == "@feat/ssh-launch-lock"
                && cand.active_pr_url.as_deref() == Some("https://github.com/org/repo/pull/12")
    ));
    assert_eq!(view.composer_text(), "@feat/ssh-launch-lock ");
    assert!(view.visible_mention_candidates().is_empty());

    assert!(view.handle_key_input("o", Some("o")).is_none());
    assert!(view.handle_key_input("k", Some("k")).is_none());
    assert!(view.handle_key_input("backspace", None).is_none());
    assert_eq!(view.composer_text(), "@feat/ssh-launch-lock o");

    let send_ev = view.handle_key_input("enter", None).unwrap();
    assert!(matches!(
        send_ev,
        TimelineViewEvent::ActionRequested(UserThreadAction::SendPrompt { ref text, ref mentions })
            if text == "@feat/ssh-launch-lock o" && mentions.len() == 1
    ));

    view.set_active_input(ActiveInputField::CommitMessage);
    for ch in ["f", "i", "x"] {
        view.handle_key_input(ch, Some(ch));
    }
    let commit_ev = view.handle_key_input("enter", None).unwrap();
    assert_eq!(
        commit_ev,
        TimelineViewEvent::ActionRequested(UserThreadAction::Commit {
            message: "fix".into()
        })
    );

    view.set_active_input(ActiveInputField::PrTitle);
    for ch in ["p", "r"] {
        view.handle_key_input(ch, Some(ch));
    }
    let pr_ev = view.handle_key_input("enter", None).unwrap();
    assert_eq!(
        pr_ev,
        TimelineViewEvent::ActionRequested(UserThreadAction::OpenPr {
            title: "pr".into()
        })
    );

    view.set_composer_text("@ssh".into());
    view.set_active_input(ActiveInputField::Composer);
    assert!(!view.visible_mention_candidates().is_empty());
    assert!(view.handle_key_input("escape", None).is_none());
    assert!(view.visible_mention_candidates().is_empty());
}

#[tokio::test]
async fn offline_rollback_covers_pins_snooze_settle_gates_stop_prompts_and_vcs_actions() {
    let mut ctrl = TimelineController::new_with_offline_host(
        "zotDebian",
        DriverKind::ClaudeStreamJson {
            binary: "claude".into(),
        },
    );
    let thread_ref = ctrl.thread_ref().clone();
    ctrl.apply_event(TimelineEvent {
        seq: SeqCursor(1),
        thread_ref: thread_ref.clone(),
        timestamp_ms: 100,
        body: TimelineEventBody::GateRequested {
            gate_id: "gate-1".into(),
            question: "Deploy staging?".into(),
        },
    });
    ctrl.apply_event(TimelineEvent {
        seq: SeqCursor(2),
        thread_ref,
        timestamp_ms: 101,
        body: TimelineEventBody::ActiveRunChanged {
            run_id: Some(RunId::from("run-7")),
        },
    });

    let err = ctrl
        .submit_action(UserThreadAction::SetPinned(true))
        .await
        .unwrap_err();
    assert!(err.message.contains("zotDebian"));
    assert!(!ctrl.is_pinned());

    let err = ctrl
        .submit_action(UserThreadAction::SetSnoozed(true))
        .await
        .unwrap_err();
    assert!(err.message.contains("zotDebian"));
    assert!(!ctrl.is_snoozed());

    let err = ctrl.submit_action(UserThreadAction::Settle).await.unwrap_err();
    assert!(err.message.contains("zotDebian"));
    assert!(!ctrl.is_settled());

    let err = ctrl
        .submit_action(UserThreadAction::ApproveGate {
            gate_id: "gate-1".into(),
            answer: Some("yes".into()),
        })
        .await
        .unwrap_err();
    assert!(err.message.contains("zotDebian"));
    assert_eq!(ctrl.latest_pending_gate_id(), Some("gate-1"));

    let err = ctrl
        .submit_action(UserThreadAction::SendPrompt {
            text: "/deny".into(),
            mentions: Vec::new(),
        })
        .await
        .unwrap_err();
    assert!(err.message.contains("zotDebian"));
    assert_eq!(ctrl.latest_pending_gate_id(), Some("gate-1"));

    let err = ctrl
        .submit_action(UserThreadAction::SendPrompt {
            text: "/stop".into(),
            mentions: Vec::new(),
        })
        .await
        .unwrap_err();
    assert!(err.message.contains("zotDebian"));
    assert_eq!(ctrl.active_run(), Some(&RunId::from("run-7")));

    for vcs_action in [
        UserThreadAction::Commit {
            message: "feat: lock".into(),
        },
        UserThreadAction::Push,
        UserThreadAction::OpenPr {
            title: "Add SSH lock".into(),
        },
    ] {
        let err = ctrl.submit_action(vcs_action).await.unwrap_err();
        assert!(err.message.contains("zotDebian"));
    }

    ctrl.submit_action(UserThreadAction::SendPrompt {
        text: "/status".into(),
        mentions: Vec::new(),
    })
    .await
    .unwrap();
    let status = ctrl.active_notice().unwrap();
    assert_eq!(status.severity, NoticeSeverity::Info);
    assert!(status.message.contains("zotDebian"));
    assert!(status.message.contains("1 pending gate"));
}

#[tokio::test]
async fn live_daemon_roundtrips_typed_stop_commit_and_rolls_back_on_environment_offline() {
    let dir = tempfile::tempdir().unwrap();
    let wt_path = init_temp_git_worktree(&dir);
    let cfg = DaemonConfig {
        state_dir: dir.path().join("state"),
        socket_path: dir.path().join("nacsond.sock"),
        loopback_port: 0,
        environment_id: EnvironmentId::local(),
    };
    let daemon = DaemonHandle::start(cfg.clone()).await.unwrap();
    let client = LocalDaemonClient::connect(cfg.socket_path.clone())
        .await
        .unwrap();

    let thread_id = ThreadId::from("th-live");
    let thread_ref = GlobalThreadRef::new(EnvironmentId::local(), thread_id.clone());
    client
        .send_command(
            &EnvironmentId::local(),
            RpcCommand::CreateThread {
                thread_id,
                title: "feat/commit-test".into(),
                kind: ThreadKind::WorktreeAgent {
                    project_id: ProjectId::from("nac-son"),
                    branch: "feat/commit-test".into(),
                    worktree_path: wt_path.clone(),
                    driver: DriverKind::ClaudeStreamJson {
                        binary: "claude".into(),
                    },
                },
                provenance: None,
                pinned: false,
            },
        )
        .await
        .unwrap();

    let page = client.fetch_thread_page(&thread_ref).await.unwrap();
    let mut ctrl = TimelineController::new(
        Arc::clone(&client),
        thread_ref.clone(),
        DriverKind::ClaudeStreamJson {
            binary: "claude".into(),
        },
    );
    ctrl.apply_page(&page);

    let mention = resolve_at_query("ssh", &sample_multi_host_summaries())
        .into_iter()
        .next()
        .unwrap();
    ctrl.submit_action(UserThreadAction::SendPrompt {
        text: "inspect this".into(),
        mentions: vec![mention],
    })
    .await
    .unwrap();
    ctrl.submit_action(UserThreadAction::SendPrompt {
        text: "/stop".into(),
        mentions: Vec::new(),
    })
    .await
    .unwrap();
    ctrl.submit_action(UserThreadAction::SetPinned(true))
        .await
        .unwrap();
    assert!(ctrl.is_pinned());
    ctrl.submit_action(UserThreadAction::SwitchDriver(DriverKind::Acp {
        binary: "opencode".into(),
        args: vec!["acp".into()],
    }))
    .await
    .unwrap();
    assert!(matches!(ctrl.current_driver(), DriverKind::Acp { .. }));

    ctrl.submit_action(UserThreadAction::Commit {
        message: "feat: initial commit".into(),
    })
    .await
    .unwrap();
    assert!(
        ctrl.active_notice()
            .is_some_and(|n| n.message.starts_with("Committed "))
    );

    let git_log = Command::new("git")
        .current_dir(&wt_path)
        .args(["log", "-1", "--pretty=%s"])
        .output()
        .unwrap();
    assert!(git_log.status.success());
    assert_eq!(
        String::from_utf8_lossy(&git_log.stdout).trim(),
        "feat: initial commit"
    );

    let updated = client.fetch_thread_page(&thread_ref).await.unwrap();
    assert!(updated.events.iter().any(|e| match &e.body {
        TimelineEventBody::PromptAppended { text, .. } => {
            text.contains("inspect this")
                && text.contains("\"version\":1")
                && text.contains("\"environment_id\":\"zotDebian\"")
        }
        _ => false,
    }));
    assert!(!updated.events.iter().any(|e| matches!(
        &e.body,
        TimelineEventBody::PromptAppended { text, .. } if text == "/stop" || text.starts_with("/commit")
    )));
    assert!(updated.events.iter().any(|e| matches!(
        &e.body,
        TimelineEventBody::ActiveRunChanged { run_id: None }
    )));
    assert!(updated.events.iter().any(|e| matches!(
        &e.body,
        TimelineEventBody::DriverSwitched {
            driver: DriverKind::Acp { .. }
        }
    )));

    client.shutdown();
    daemon.shutdown().await;

    let (_off_dir, off_sock) =
        spawn_offline_daemon_socket(EnvironmentId::from("zotDebian")).await;
    let offline_client = LocalDaemonClient::connect(off_sock).await.unwrap();
    let mut offline_ctrl = TimelineController::new(
        Arc::clone(&offline_client),
        GlobalThreadRef::new(EnvironmentId::from("zotDebian"), ThreadId::from("th-off")),
        DriverKind::CodexAppServer {
            binary: "codex".into(),
        },
    );
    let err = offline_ctrl
        .submit_action(UserThreadAction::SwitchDriver(DriverKind::Acp {
            binary: "opencode".into(),
            args: vec!["acp".into()],
        }))
        .await
        .unwrap_err();
    assert!(err.message.contains("zotDebian"));
    assert!(matches!(
        offline_ctrl.current_driver(),
        DriverKind::CodexAppServer { .. }
    ));
    offline_client.shutdown();
}

#[tokio::test]
async fn provenance_worker_mail_and_rotation_jump_targets_work() {
    let parent = GlobalThreadRef::new(EnvironmentId::from("zotDebian"), ThreadId::from("bot-1"));
    let child = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-child"));
    let successor = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("bot-2"));

    let mut ctrl = TimelineController::new_with_offline_host(
        "local",
        DriverKind::ClaudeStreamJson {
            binary: "claude".into(),
        },
    );
    ctrl.apply_page(&TimelinePage {
        thread_ref: ctrl.thread_ref().clone(),
        events: vec![
            TimelineEvent {
                seq: SeqCursor(1),
                thread_ref: ctrl.thread_ref().clone(),
                timestamp_ms: 1,
                body: TimelineEventBody::ThreadCreated {
                    title: "bot-session".into(),
                    kind: ThreadKind::BotSession {
                        profile: "poteto".into(),
                        driver: DriverKind::ClaudeStreamJson {
                            binary: "claude".into(),
                        },
                        tokens_used: 42_000,
                        handoff_at_tokens: DEFAULT_HANDOFF_AT_TOKENS,
                    },
                    provenance: Some(Provenance {
                        parent_thread: parent.clone(),
                        trigger_source: TriggerSource::GatewayChannel,
                        root_dispatch_id: DispatchId::from("dp-1"),
                    }),
                },
            },
            TimelineEvent {
                seq: SeqCursor(2),
                thread_ref: ctrl.thread_ref().clone(),
                timestamp_ms: 2,
                body: TimelineEventBody::WorkerMailReceived {
                    mail: WorkerMail::WorkerDone {
                        child: child.clone(),
                        diff_added: 12,
                        diff_removed: 3,
                        summary: "done".into(),
                    },
                },
            },
            TimelineEvent {
                seq: SeqCursor(3),
                thread_ref: ctrl.thread_ref().clone(),
                timestamp_ms: 3,
                body: TimelineEventBody::ThreadRotated {
                    successor: successor.clone(),
                },
            },
        ],
        next_before_seq: None,
        history_etag: Etag::from_hash_hex("abc"),
    });

    assert_eq!(ctrl.provenance().map(|p| &p.parent_thread), Some(&parent));
    assert_eq!(
        ctrl.token_progress(),
        Some((42_000, DEFAULT_HANDOFF_AT_TOKENS))
    );
    assert_eq!(
        format_token_progress(42_000, DEFAULT_HANDOFF_AT_TOKENS),
        "42,000 / 120,000 tok"
    );

    ctrl.submit_action(UserThreadAction::JumpToThread(parent.clone()))
        .await
        .unwrap();
    assert_eq!(ctrl.last_jump_target(), Some(&parent));
    ctrl.submit_action(UserThreadAction::JumpToThread(child.clone()))
        .await
        .unwrap();
    assert_eq!(ctrl.last_jump_target(), Some(&child));
    ctrl.submit_action(UserThreadAction::JumpToThread(successor.clone()))
        .await
        .unwrap();
    assert_eq!(ctrl.last_jump_target(), Some(&successor));
}

#[test]
fn prose_callout_split_and_typography_tokens_match_plex_series_and_mono_mode() {
    let segments = split_prose_and_callouts(
        "Opening summary.\n> Rule one from SOUL.md\n> Rule two\nClosing note.",
    );
    assert_eq!(
        segments,
        vec![
            TextSegment::Prose("Opening summary.".into()),
            TextSegment::Callout("Rule one from SOUL.md\nRule two".into()),
            TextSegment::Prose("Closing note.".into()),
        ]
    );

    let series = OpenCodePlexTheme::new(ThemePolarity::Paper, FontMode::PlexSeries);
    let tokens = TimelineChromeTokens::from_theme(series);
    assert_eq!(tokens.canvas, gpui::rgb(PAPER_CANVAS));
    assert_eq!(tokens.ink, gpui::rgb(CHARCOAL_INK));
    assert_eq!(tokens.corner_radius, gpui::px(RADIUS_PX));
    assert_eq!(tokens.hairline_width, gpui::px(HAIRLINE_PX));
    assert_eq!(tokens.chrome_font.family.as_ref(), "IBM Plex Mono");
    assert_eq!(tokens.prose_font.family.as_ref(), "IBM Plex Sans");
    assert_eq!(tokens.callout_font.family.as_ref(), "IBM Plex Serif");
    assert!(
        tokens
            .tabular_font
            .features
            .tag_value_list()
            .iter()
            .any(|(tag, val)| tag == "tnum" && *val == 1)
    );
    assert!(f32::from(tokens.header_font_px) >= MIN_FONT_PX);
    assert!(f32::from(tokens.body_font_px) >= MIN_FONT_PX);
    assert!(f32::from(tokens.callout_font_px) >= MIN_FONT_PX);
    assert!(f32::from(tokens.meta_font_px) >= MIN_FONT_PX);
    assert!(f32::from(tokens.badge_font_px) >= MIN_FONT_PX);

    let mono = OpenCodePlexTheme::new(ThemePolarity::Charcoal, FontMode::PurePlexMono);
    let mono_tokens = TimelineChromeTokens::from_theme(mono);
    assert_eq!(mono_tokens.canvas, gpui::rgb(DARK_CANVAS));
    assert_eq!(mono_tokens.prose_font.family.as_ref(), "IBM Plex Mono");
    assert_eq!(mono_tokens.callout_font.family.as_ref(), "IBM Plex Mono");
}
