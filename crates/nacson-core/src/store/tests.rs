use super::*;
use crate::snapshot::PayloadSelection;
use nacson_proto::{DispatchId, DriverKind, MAX_EVENTS_PER_PAGE, TimelineEventBody, TimelinePage};
use rusqlite::{Connection, params};
use tempfile::tempdir;

fn bot_kind(profile: &str, handoff_at_tokens: u64) -> ThreadKind {
    ThreadKind::BotSession {
        profile: profile.into(),
        driver: DriverKind::ClaudeStreamJson {
            binary: "claude".into(),
        },
        tokens_used: 0,
        handoff_at_tokens,
    }
}

fn worktree_kind(dir: &Path, branch: &str) -> ThreadKind {
    ThreadKind::WorktreeAgent {
        project_id: ProjectId::from("nac-son"),
        branch: branch.into(),
        worktree_path: dir.join(branch.replace('/', "-")),
        driver: DriverKind::Acp {
            binary: "agy".into(),
            args: vec!["acp".into()],
        },
    }
}

fn create_worktree(
    store: &StateStore,
    dir: &Path,
    thread_id: &ThreadId,
    title: &str,
    provenance: Option<Provenance>,
) -> SeqCursor {
    store
        .apply(CoreCommand::CreateThread {
            thread_id: thread_id.clone(),
            title: title.into(),
            kind: worktree_kind(dir, title),
            provenance,
            pinned: false,
        })
        .unwrap()
}

fn drain_broadcast(rx: &mut broadcast::Receiver<TimelineEvent>) -> Vec<TimelineEvent> {
    let mut events = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        events.push(ev);
    }
    events
}

fn decode_page(payload: &PrebuiltPayload) -> TimelinePage {
    postcard::from_bytes(&payload.postcard_bytes).unwrap()
}

#[test]
fn worker_progress_stays_quiet_until_worker_done_and_handoff_rewires_active_children() {
    let dir = tempdir().unwrap();
    let store = StateStore::open(&dir.path().join("state.db"), EnvironmentId::local()).unwrap();
    let bot_id = ThreadId::from("bot-poteto");
    store
        .apply(CoreCommand::CreateThread {
            thread_id: bot_id.clone(),
            title: "@poteto".into(),
            kind: bot_kind("poteto", 120_000),
            provenance: None,
            pinned: true,
        })
        .unwrap();

    let child_id = ThreadId::from("wt-1");
    create_worktree(
        &store,
        dir.path(),
        &child_id,
        "feat/lock",
        Some(Provenance {
            parent_thread: GlobalThreadRef::new(EnvironmentId::local(), bot_id.clone()),
            trigger_source: TriggerSource::EditorSessionBridge,
            root_dispatch_id: DispatchId::from("dp-1"),
        }),
    );
    store
        .apply(CoreCommand::SetActiveRun {
            thread_id: child_id.clone(),
            run_id: Some(RunId::from("r1")),
        })
        .unwrap();
    assert_eq!(store.thread_bucket(&child_id).unwrap(), ShelfBucket::Working);

    store
        .apply(CoreCommand::RecordTokenUsage {
            thread_id: bot_id.clone(),
            tokens_used: 125_000,
        })
        .unwrap();
    assert_eq!(store.thread_bucket(&bot_id).unwrap(), ShelfBucket::Settled);
    let successor_id = store.active_pinned_bot("poteto").unwrap();
    assert_ne!(successor_id, bot_id);

    store
        .apply(CoreCommand::DeliverWorkerMail {
            mail: WorkerMail::WorkerDone {
                child: GlobalThreadRef::new(EnvironmentId::local(), child_id.clone()),
                diff_added: 42,
                diff_removed: 8,
                summary: "tests green".into(),
            },
        })
        .unwrap();
    assert_eq!(
        store.thread_bucket(&child_id).unwrap(),
        ShelfBucket::ActiveNeedsAttention
    );
    assert_eq!(store.mail_count(&successor_id).unwrap(), 1);
}

#[test]
fn handoff_rotation_leaves_settled_children_on_predecessor_and_logs_active_children() {
    let dir = tempdir().unwrap();
    let store = StateStore::open(&dir.path().join("state.db"), EnvironmentId::local()).unwrap();
    let bot_id = ThreadId::from("bot-poteto");
    store
        .apply(CoreCommand::CreateThread {
            thread_id: bot_id.clone(),
            title: "@poteto".into(),
            kind: bot_kind("poteto", 120_000),
            provenance: None,
            pinned: true,
        })
        .unwrap();

    let settled_child = ThreadId::from("wt-settled");
    let active_child = ThreadId::from("wt-active");
    for (id, branch) in [(&settled_child, "feat/old"), (&active_child, "feat/live")] {
        create_worktree(
            &store,
            dir.path(),
            id,
            branch,
            Some(Provenance {
                parent_thread: GlobalThreadRef::new(EnvironmentId::local(), bot_id.clone()),
                trigger_source: TriggerSource::EditorSessionBridge,
                root_dispatch_id: DispatchId::from("dp-2"),
            }),
        );
    }
    store
        .apply(CoreCommand::SettleThread {
            thread_id: settled_child.clone(),
        })
        .unwrap();
    store
        .apply(CoreCommand::SetActiveRun {
            thread_id: active_child.clone(),
            run_id: Some(RunId::from("run-live")),
        })
        .unwrap();

    store
        .apply(CoreCommand::RecordTokenUsage {
            thread_id: bot_id.clone(),
            tokens_used: 120_000,
        })
        .unwrap();
    let successor_id = store.active_pinned_bot("poteto").unwrap();

    let summaries = store.summaries();
    let settled_summary = summaries
        .iter()
        .find(|s| s.thread_ref.thread_id == settled_child)
        .unwrap();
    let active_summary = summaries
        .iter()
        .find(|s| s.thread_ref.thread_id == active_child)
        .unwrap();
    assert_eq!(
        settled_summary.parent_thread,
        Some(GlobalThreadRef::new(EnvironmentId::local(), bot_id.clone()))
    );
    assert_eq!(
        active_summary.parent_thread,
        Some(GlobalThreadRef::new(
            EnvironmentId::local(),
            successor_id.clone()
        ))
    );

    let succ_page = decode_page(&store.history_page_snapshot(&successor_id, None).unwrap());
    let handoff_event = succ_page
        .events
        .iter()
        .find_map(|e| match &e.body {
            TimelineEventBody::PromptAppended {
                text,
                trigger_source: TriggerSource::Handoff,
            } => Some(text.as_str()),
            _ => None,
        })
        .expect("successor carries handoff summary event");
    assert!(handoff_event.contains("wt-active"));
    assert!(!handoff_event.contains("wt-settled"));

    store
        .apply(CoreCommand::RecordTokenUsage {
            thread_id: bot_id,
            tokens_used: 130_000,
        })
        .unwrap();
    assert_eq!(store.active_pinned_bot("poteto").unwrap(), successor_id);
    assert_eq!(
        store
            .summaries()
            .iter()
            .filter(|s| s.title == "@poteto")
            .count(),
        2
    );
}

#[test]
fn history_page_snapshot_paginates_at_100_events_newest_tail_first() {
    let dir = tempdir().unwrap();
    let store = StateStore::open(&dir.path().join("state.db"), EnvironmentId::local()).unwrap();
    let thread_id = ThreadId::from("wt-page");
    create_worktree(&store, dir.path(), &thread_id, "feat/pagination", None);

    for i in 2..=100u64 {
        store
            .apply(CoreCommand::AppendPrompt {
                thread_id: thread_id.clone(),
                text: format!("msg {i}"),
                trigger_source: TriggerSource::Operator,
            })
            .unwrap();
    }
    let exact_100 = decode_page(&store.history_page_snapshot(&thread_id, None).unwrap());
    assert_eq!(exact_100.events.len(), MAX_EVENTS_PER_PAGE);
    assert_eq!(exact_100.events.first().unwrap().seq, SeqCursor(1));
    assert_eq!(exact_100.events.last().unwrap().seq, SeqCursor(100));
    assert_eq!(exact_100.next_before_seq, None);

    store
        .apply(CoreCommand::AppendPrompt {
            thread_id: thread_id.clone(),
            text: "msg 101".into(),
            trigger_source: TriggerSource::Operator,
        })
        .unwrap();
    let page_101 = decode_page(&store.history_page_snapshot(&thread_id, None).unwrap());
    assert_eq!(page_101.events.len(), MAX_EVENTS_PER_PAGE);
    assert_eq!(page_101.events.first().unwrap().seq, SeqCursor(2));
    assert_eq!(page_101.events.last().unwrap().seq, SeqCursor(101));
    assert_eq!(page_101.next_before_seq, Some(SeqCursor(2)));

    for i in 102..=205u64 {
        store
            .apply(CoreCommand::AppendPrompt {
                thread_id: thread_id.clone(),
                text: format!("msg {i}"),
                trigger_source: TriggerSource::Operator,
            })
            .unwrap();
    }

    let tail_first = store.history_page_snapshot(&thread_id, None).unwrap();
    let tail_second = store.history_page_snapshot(&thread_id, None).unwrap();
    assert!(Arc::ptr_eq(&tail_first, &tail_second));

    let summary = store
        .summaries()
        .into_iter()
        .find(|s| s.thread_ref.thread_id == thread_id)
        .unwrap();
    assert_eq!(
        tail_first.select(Some(summary.history_etag.as_str()), Some("zstd"), false),
        PayloadSelection::NotModified {
            etag: tail_first.etag.clone(),
        }
    );

    let tail_page = decode_page(&tail_first);
    assert_eq!(tail_page.events.len(), 100);
    assert_eq!(tail_page.events.first().unwrap().seq, SeqCursor(106));
    assert_eq!(tail_page.events.last().unwrap().seq, SeqCursor(205));
    assert_eq!(tail_page.next_before_seq, Some(SeqCursor(106)));

    let mid_page = decode_page(
        &store
            .history_page_snapshot(&thread_id, tail_page.next_before_seq)
            .unwrap(),
    );
    assert_eq!(mid_page.events.len(), 100);
    assert_eq!(mid_page.events.first().unwrap().seq, SeqCursor(6));
    assert_eq!(mid_page.events.last().unwrap().seq, SeqCursor(105));
    assert_eq!(mid_page.next_before_seq, Some(SeqCursor(6)));

    let head_page = decode_page(
        &store
            .history_page_snapshot(&thread_id, mid_page.next_before_seq)
            .unwrap(),
    );
    assert_eq!(head_page.events.len(), 5);
    assert_eq!(head_page.events.first().unwrap().seq, SeqCursor(1));
    assert_eq!(head_page.events.last().unwrap().seq, SeqCursor(5));
    assert_eq!(head_page.next_before_seq, None);

    let empty_page = decode_page(
        &store
            .history_page_snapshot(&thread_id, Some(SeqCursor(1)))
            .unwrap(),
    );
    assert!(empty_page.events.is_empty());
    assert_eq!(empty_page.next_before_seq, None);
}

#[test]
fn append_prompt_resolves_thread_and_bot_mentions_against_summaries() {
    let dir = tempdir().unwrap();
    let store = StateStore::open(&dir.path().join("state.db"), EnvironmentId::local()).unwrap();
    let old_bot = ThreadId::from("bot-poteto");
    store
        .apply(CoreCommand::CreateThread {
            thread_id: old_bot.clone(),
            title: "@poteto".into(),
            kind: bot_kind("poteto", 100_000),
            provenance: None,
            pinned: true,
        })
        .unwrap();
    store
        .apply(CoreCommand::RecordTokenUsage {
            thread_id: old_bot,
            tokens_used: 100_000,
        })
        .unwrap();
    let active_bot = store.active_pinned_bot("poteto").unwrap();

    let child_id = ThreadId::from("wt-1");
    create_worktree(
        &store,
        dir.path(),
        &child_id,
        "feat/lock",
        Some(Provenance {
            parent_thread: GlobalThreadRef::new(EnvironmentId::local(), active_bot.clone()),
            trigger_source: TriggerSource::Operator,
            root_dispatch_id: DispatchId::from("dp-m"),
        }),
    );
    store
        .apply(CoreCommand::DeliverWorkerMail {
            mail: WorkerMail::WorkerDone {
                child: GlobalThreadRef::new(EnvironmentId::local(), child_id.clone()),
                diff_added: 12,
                diff_removed: 3,
                summary: "ready".into(),
            },
        })
        .unwrap();

    let prompt_text =
        "check @feat/lock, inspect @wt-1, ask @poteto. Ignore @missing and dev@example.com";
    let seq = store
        .apply(CoreCommand::AppendPrompt {
            thread_id: active_bot.clone(),
            text: prompt_text.into(),
            trigger_source: TriggerSource::Operator,
        })
        .unwrap();

    let mentions = store.prompt_mentions(seq).unwrap();
    assert_eq!(mentions.len(), 3);
    assert_eq!(mentions[0].handle, "feat/lock");
    assert_eq!(mentions[0].thread_ref.thread_id, child_id);
    assert_eq!(mentions[0].diff_stats, Some((12, 3)));
    assert_eq!(mentions[0].bucket, ShelfBucket::ActiveNeedsAttention);
    assert_eq!(mentions[1].handle, "wt-1");
    assert_eq!(mentions[1].thread_ref.thread_id, child_id);
    assert_eq!(mentions[2].handle, "poteto");
    assert_eq!(mentions[2].thread_ref.thread_id, active_bot);
    assert_eq!(mentions[2].bucket, ShelfBucket::Pinned);

    let page = decode_page(&store.history_page_snapshot(&active_bot, None).unwrap());
    let event = page.events.iter().find(|e| e.seq == seq).unwrap();
    assert!(matches!(
        &event.body,
        TimelineEventBody::PromptAppended { text, .. } if text == prompt_text
    ));
}

#[test]
fn sqlite_wal_store_rehydrates_full_state_and_snapshots_across_restart() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("state.db");
    let bot_id = ThreadId::from("bot-poteto");
    let child_id = ThreadId::from("wt-1");
    let snoozed_id = ThreadId::from("wt-2");

    let (successor_id, prompt_seq, pre_catalog_etag, pre_child_etag, pre_last_seq) = {
        let store = StateStore::open(&db_path, EnvironmentId::local()).unwrap();
        store
            .apply(CoreCommand::CreateThread {
                thread_id: bot_id.clone(),
                title: "@poteto".into(),
                kind: bot_kind("poteto", 120_000),
                provenance: None,
                pinned: true,
            })
            .unwrap();
        create_worktree(
            &store,
            dir.path(),
            &child_id,
            "feat/wal",
            Some(Provenance {
                parent_thread: GlobalThreadRef::new(EnvironmentId::local(), bot_id.clone()),
                trigger_source: TriggerSource::EditorSessionBridge,
                root_dispatch_id: DispatchId::from("dp-w"),
            }),
        );
        create_worktree(&store, dir.path(), &snoozed_id, "feat/later", None);
        store
            .apply(CoreCommand::SnoozeThread {
                thread_id: snoozed_id.clone(),
                snoozed: true,
            })
            .unwrap();
        store
            .apply(CoreCommand::SetActiveRun {
                thread_id: child_id.clone(),
                run_id: Some(RunId::from("run-wal")),
            })
            .unwrap();
        store
            .apply(CoreCommand::RecordTokenUsage {
                thread_id: bot_id.clone(),
                tokens_used: 121_000,
            })
            .unwrap();
        let successor_id = store.active_pinned_bot("poteto").unwrap();

        store
            .apply(CoreCommand::DeliverWorkerMail {
                mail: WorkerMail::WorkerDone {
                    child: GlobalThreadRef::new(EnvironmentId::local(), child_id.clone()),
                    diff_added: 7,
                    diff_removed: 1,
                    summary: "wal done".into(),
                },
            })
            .unwrap();
        store
            .apply(CoreCommand::RequestGate {
                thread_id: child_id.clone(),
                gate_id: "g-1".into(),
                question: "ship?".into(),
            })
            .unwrap();
        let prompt_seq = store
            .apply(CoreCommand::AppendPrompt {
                thread_id: successor_id.clone(),
                text: "review @feat/wal".into(),
                trigger_source: TriggerSource::Operator,
            })
            .unwrap();

        let catalog_etag = store.catalog_snapshot().etag.clone();
        let child_etag = store
            .history_page_snapshot(&child_id, None)
            .unwrap()
            .etag
            .clone();
        (successor_id, prompt_seq, catalog_etag, child_etag, prompt_seq)
    };

    let raw_conn = Connection::open(&db_path).unwrap();
    let mode: String = raw_conn
        .query_row("PRAGMA journal_mode", [], |r| r.get(0))
        .unwrap();
    assert_eq!(mode.to_ascii_lowercase(), "wal");
    let mut opts_stmt = raw_conn.prepare("PRAGMA compile_options").unwrap();
    let has_fts5 = opts_stmt
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .filter_map(Result::ok)
        .any(|opt| opt == "ENABLE_FTS5");
    assert!(has_fts5, "bundled sqlite must include ENABLE_FTS5");
    drop(opts_stmt);
    drop(raw_conn);

    let reopened = StateStore::open(&db_path, EnvironmentId::local()).unwrap();
    assert_eq!(reopened.thread_bucket(&bot_id).unwrap(), ShelfBucket::Settled);
    assert_eq!(
        reopened.thread_bucket(&successor_id).unwrap(),
        ShelfBucket::Pinned
    );
    assert_eq!(reopened.active_pinned_bot("poteto").unwrap(), successor_id);
    assert_eq!(
        reopened.thread_bucket(&child_id).unwrap(),
        ShelfBucket::ActiveNeedsAttention
    );
    assert_eq!(
        reopened.thread_bucket(&snoozed_id).unwrap(),
        ShelfBucket::Snoozed
    );
    assert_eq!(reopened.mail_count(&successor_id).unwrap(), 1);
    assert_eq!(reopened.catalog_snapshot().etag, pre_catalog_etag);
    assert_eq!(
        reopened.history_page_snapshot(&child_id, None).unwrap().etag,
        pre_child_etag
    );

    let mentions = reopened.prompt_mentions(prompt_seq).unwrap();
    assert_eq!(mentions.len(), 1);
    assert_eq!(mentions[0].thread_ref.thread_id, child_id);
    assert_eq!(mentions[0].diff_stats, Some((7, 1)));

    let (replayed, mut rx) = reopened.subscribe_deltas(SeqCursor(0));
    assert_eq!(replayed.last().unwrap().seq, pre_last_seq);

    let next_seq = reopened
        .apply(CoreCommand::ResolveGate {
            thread_id: child_id,
            gate_id: "g-1".into(),
            approved: true,
            answer: Some("go".into()),
        })
        .unwrap();
    assert!(next_seq > pre_last_seq);
    assert_eq!(rx.try_recv().unwrap().seq.0, pre_last_seq.0 + 1);
}

#[test]
fn gates_failure_snooze_pin_and_settle_transitions_and_errors() {
    let dir = tempdir().unwrap();
    let store = StateStore::open(&dir.path().join("state.db"), EnvironmentId::local()).unwrap();
    let bot_id = ThreadId::from("bot-lead");
    let worker_id = ThreadId::from("wt-fail");
    let missing = ThreadId::from("no-such-thread");

    assert!(matches!(
        store.thread_bucket(&missing),
        Err(CoreError::ThreadNotFound(_))
    ));
    assert!(matches!(
        store.history_page_snapshot(&missing, None),
        Err(CoreError::ThreadNotFound(_))
    ));
    assert!(matches!(
        store.history_page_snapshot(&missing, Some(SeqCursor(10))),
        Err(CoreError::ThreadNotFound(_))
    ));

    store
        .apply(CoreCommand::CreateThread {
            thread_id: bot_id.clone(),
            title: "@lead".into(),
            kind: bot_kind("lead", 120_000),
            provenance: None,
            pinned: true,
        })
        .unwrap();
    assert!(matches!(
        store.apply(CoreCommand::CreateThread {
            thread_id: bot_id.clone(),
            title: "@lead".into(),
            kind: bot_kind("lead", 120_000),
            provenance: None,
            pinned: true,
        }),
        Err(CoreError::ThreadAlreadyExists(_))
    ));

    create_worktree(
        &store,
        dir.path(),
        &worker_id,
        "feat/fail",
        Some(Provenance {
            parent_thread: GlobalThreadRef::new(EnvironmentId::local(), bot_id.clone()),
            trigger_source: TriggerSource::Operator,
            root_dispatch_id: DispatchId::from("dp-f"),
        }),
    );
    assert!(matches!(
        store.apply(CoreCommand::RecordTokenUsage {
            thread_id: worker_id.clone(),
            tokens_used: 100,
        }),
        Err(CoreError::InvalidState(_))
    ));

    store
        .apply(CoreCommand::RequestGate {
            thread_id: worker_id.clone(),
            gate_id: "g1".into(),
            question: "approve?".into(),
        })
        .unwrap();
    store
        .apply(CoreCommand::SnoozeThread {
            thread_id: worker_id.clone(),
            snoozed: true,
        })
        .unwrap();
    assert_eq!(
        store.thread_bucket(&worker_id).unwrap(),
        ShelfBucket::ActiveNeedsAttention
    );
    assert!(matches!(
        store.apply(CoreCommand::ResolveGate {
            thread_id: worker_id.clone(),
            gate_id: "missing".into(),
            approved: false,
            answer: None,
        }),
        Err(CoreError::GateNotFound { .. })
    ));
    store
        .apply(CoreCommand::ResolveGate {
            thread_id: worker_id.clone(),
            gate_id: "g1".into(),
            approved: true,
            answer: None,
        })
        .unwrap();
    assert_eq!(store.thread_bucket(&worker_id).unwrap(), ShelfBucket::Snoozed);

    store
        .apply(CoreCommand::DeliverWorkerMail {
            mail: WorkerMail::WorkerFailed {
                child: GlobalThreadRef::new(EnvironmentId::local(), worker_id.clone()),
                reason: "boom".into(),
            },
        })
        .unwrap();
    assert_eq!(
        store.thread_bucket(&worker_id).unwrap(),
        ShelfBucket::ActiveNeedsAttention
    );
    assert_eq!(store.mail_count(&bot_id).unwrap(), 1);

    store
        .apply(CoreCommand::SetPinned {
            thread_id: worker_id.clone(),
            pinned: true,
        })
        .unwrap();
    store
        .apply(CoreCommand::DeliverWorkerMail {
            mail: WorkerMail::DecisionGateRequested {
                child: GlobalThreadRef::new(EnvironmentId::local(), worker_id.clone()),
                gate_id: "g2".into(),
                question: "retry?".into(),
            },
        })
        .unwrap();
    assert_eq!(store.mail_count(&bot_id).unwrap(), 2);
    assert_eq!(
        store.thread_bucket(&worker_id).unwrap(),
        ShelfBucket::ActiveNeedsAttention
    );

    store
        .apply(CoreCommand::SettleThread {
            thread_id: worker_id.clone(),
        })
        .unwrap();
    assert_eq!(store.thread_bucket(&worker_id).unwrap(), ShelfBucket::Settled);
}

#[test]
fn subscribe_deltas_replays_after_cursor_and_streams_live_events_without_gaps() {
    let dir = tempdir().unwrap();
    let store = StateStore::open(&dir.path().join("state.db"), EnvironmentId::local()).unwrap();
    let thread_id = ThreadId::from("wt-stream");

    let seq1 = create_worktree(&store, dir.path(), &thread_id, "feat/stream", None);
    let seq2 = store
        .apply(CoreCommand::AppendPrompt {
            thread_id: thread_id.clone(),
            text: "one".into(),
            trigger_source: TriggerSource::Operator,
        })
        .unwrap();
    let seq3 = store
        .apply(CoreCommand::AppendPrompt {
            thread_id: thread_id.clone(),
            text: "two".into(),
            trigger_source: TriggerSource::Operator,
        })
        .unwrap();
    assert_eq!((seq1, seq2, seq3), (SeqCursor(1), SeqCursor(2), SeqCursor(3)));

    let (replayed, mut rx) = store.subscribe_deltas(SeqCursor(1));
    let replayed_seqs: Vec<u64> = replayed.iter().map(|e| e.seq.0).collect();
    assert_eq!(replayed_seqs, vec![2, 3]);

    let seq4 = store
        .apply(CoreCommand::AppendPrompt {
            thread_id: thread_id.clone(),
            text: "three".into(),
            trigger_source: TriggerSource::Operator,
        })
        .unwrap();
    let seq5 = store
        .apply(CoreCommand::AppendPrompt {
            thread_id,
            text: "four".into(),
            trigger_source: TriggerSource::Operator,
        })
        .unwrap();
    assert_eq!((seq4, seq5), (SeqCursor(4), SeqCursor(5)));
    assert_eq!(rx.try_recv().unwrap().seq, SeqCursor(4));
    assert_eq!(rx.try_recv().unwrap().seq, SeqCursor(5));
    assert!(rx.try_recv().is_err());
}

#[test]
fn deliver_worker_mail_without_local_parent_persists_broadcasts_and_counts_mail() {
    let dir = tempdir().unwrap();
    let store = StateStore::open(&dir.path().join("state.db"), EnvironmentId::local()).unwrap();
    let standalone = ThreadId::from("wt-standalone");
    let remote_child = ThreadId::from("wt-remote-parent");

    create_worktree(&store, dir.path(), &standalone, "feat/standalone", None);
    store
        .apply(CoreCommand::SetActiveRun {
            thread_id: standalone.clone(),
            run_id: Some(RunId::from("r-standalone")),
        })
        .unwrap();

    create_worktree(
        &store,
        dir.path(),
        &remote_child,
        "feat/remote",
        Some(Provenance {
            parent_thread: GlobalThreadRef::new(
                EnvironmentId::from("zotDebian"),
                ThreadId::from("bot-remote"),
            ),
            trigger_source: TriggerSource::EditorSessionBridge,
            root_dispatch_id: DispatchId::from("dp-remote"),
        }),
    );
    store
        .apply(CoreCommand::SetActiveRun {
            thread_id: remote_child.clone(),
            run_id: Some(RunId::from("r-remote")),
        })
        .unwrap();

    let (_, mut rx) = store.subscribe_deltas(SeqCursor(0));
    let standalone_cases = [WorkerMail::WorkerDone {
        child: GlobalThreadRef::new(EnvironmentId::local(), standalone.clone()),
        diff_added: 19,
        diff_removed: 4,
        summary: "standalone complete".into(),
    }];
    let remote_cases = [
        WorkerMail::WorkerDone {
            child: GlobalThreadRef::new(EnvironmentId::local(), remote_child.clone()),
            diff_added: 3,
            diff_removed: 1,
            summary: "remote done".into(),
        },
        WorkerMail::WorkerFailed {
            child: GlobalThreadRef::new(EnvironmentId::local(), remote_child.clone()),
            reason: "remote boom".into(),
        },
        WorkerMail::DecisionGateRequested {
            child: GlobalThreadRef::new(EnvironmentId::local(), remote_child.clone()),
            gate_id: "g-remote".into(),
            question: "proceed?".into(),
        },
    ];

    for (target, cases) in [
        (&standalone, standalone_cases.as_slice()),
        (&remote_child, remote_cases.as_slice()),
    ] {
        for (idx, expected_mail) in cases.iter().enumerate() {
            let seq = store
                .apply(CoreCommand::DeliverWorkerMail {
                    mail: expected_mail.clone(),
                })
                .unwrap();
            assert_eq!(store.mail_count(target).unwrap(), idx + 1);
            let page = decode_page(&store.history_page_snapshot(target, None).unwrap());
            assert!(page.events.iter().any(|e| {
                e.seq == seq
                    && matches!(&e.body, TimelineEventBody::WorkerMailReceived { mail } if mail == expected_mail)
            }));
            let broadcast = drain_broadcast(&mut rx);
            assert!(broadcast.iter().any(|e| {
                e.seq == seq
                    && &e.thread_ref.thread_id == target
                    && matches!(&e.body, TimelineEventBody::WorkerMailReceived { mail } if mail == expected_mail)
            }));
        }
    }
}

#[test]
fn append_prompt_clearing_unread_or_failed_returns_bucket_changed_seq() {
    let dir = tempdir().unwrap();
    let store = StateStore::open(&dir.path().join("state.db"), EnvironmentId::local()).unwrap();
    for (id, mail) in [
        (
            ThreadId::from("wt-unread"),
            WorkerMail::WorkerDone {
                child: GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-unread")),
                diff_added: 5,
                diff_removed: 2,
                summary: "ready".into(),
            },
        ),
        (
            ThreadId::from("wt-failed"),
            WorkerMail::WorkerFailed {
                child: GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-failed")),
                reason: "exit 1".into(),
            },
        ),
    ] {
        create_worktree(&store, dir.path(), &id, id.as_str(), None);
        let before_prompt = store
            .apply(CoreCommand::DeliverWorkerMail { mail })
            .unwrap();
        assert_eq!(
            store.thread_bucket(&id).unwrap(),
            ShelfBucket::ActiveNeedsAttention
        );

        let (_, mut rx) = store.subscribe_deltas(before_prompt);
        let returned_seq = store
            .apply(CoreCommand::AppendPrompt {
                thread_id: id.clone(),
                text: "follow up".into(),
                trigger_source: TriggerSource::Operator,
            })
            .unwrap();
        let events = drain_broadcast(&mut rx);
        assert_eq!(events.len(), 2);
        assert!(matches!(
            events[0].body,
            TimelineEventBody::PromptAppended { .. }
        ));
        assert!(matches!(
            events[1].body,
            TimelineEventBody::BucketChanged {
                bucket: ShelfBucket::Settled
            }
        ));
        assert_eq!(events[1].seq.0, events[0].seq.0 + 1);
        assert_eq!(returned_seq, events[1].seq);
        assert_eq!(store.thread_bucket(&id).unwrap(), ShelfBucket::Settled);
    }
}

#[test]
fn subscribe_deltas_bounds_replay_to_newest_1000_events_in_ascending_order() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("state.db");
    let store = StateStore::open(&db_path, EnvironmentId::local()).unwrap();
    let thread_id = ThreadId::from("wt-many");
    create_worktree(&store, dir.path(), &thread_id, "feat/many", None);

    let total_events = (MAX_DELTA_REPLAY_EVENTS as u64) + 50;
    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch("BEGIN").unwrap();
    for i in 2..=total_events {
        let body_json = serde_json::to_string(&TimelineEventBody::PromptAppended {
            text: format!("msg {i}"),
            trigger_source: TriggerSource::Operator,
        })
        .unwrap();
        conn.execute(
            "INSERT INTO events (thread_id, timestamp_ms, body_json) VALUES (?1, ?2, ?3)",
            params![thread_id.as_str(), i64::try_from(i).unwrap(), body_json],
        )
        .unwrap();
    }
    conn.execute_batch("COMMIT").unwrap();

    let (replayed, truncated, _rx) = store.subscribe_deltas_checked(SeqCursor(0)).unwrap();
    assert!(truncated);
    assert_eq!(replayed.len(), MAX_DELTA_REPLAY_EVENTS);
    assert_eq!(replayed.first().unwrap().seq, SeqCursor(51));
    assert_eq!(replayed.last().unwrap().seq, SeqCursor(total_events));
    assert!(replayed.windows(2).all(|w| w[0].seq < w[1].seq));

    let (exact, exact_truncated, _rx) = store.subscribe_deltas_checked(SeqCursor(50)).unwrap();
    assert!(!exact_truncated);
    assert_eq!(exact.len(), MAX_DELTA_REPLAY_EVENTS);
    assert_eq!(exact.first().unwrap().seq, SeqCursor(51));
    assert_eq!(exact.last().unwrap().seq, SeqCursor(total_events));
}

#[test]
fn handoff_rotation_emits_active_run_snooze_and_gate_clearing_deltas() {
    let dir = tempdir().unwrap();
    let store = StateStore::open(&dir.path().join("state.db"), EnvironmentId::local()).unwrap();
    let bot_id = ThreadId::from("bot-rot");
    store
        .apply(CoreCommand::CreateThread {
            thread_id: bot_id.clone(),
            title: "@rot".into(),
            kind: bot_kind("rot", 100_000),
            provenance: None,
            pinned: true,
        })
        .unwrap();
    let child_id = ThreadId::from("wt-rot-child");
    create_worktree(
        &store,
        dir.path(),
        &child_id,
        "feat/rot-child",
        Some(Provenance {
            parent_thread: GlobalThreadRef::new(EnvironmentId::local(), bot_id.clone()),
            trigger_source: TriggerSource::Operator,
            root_dispatch_id: DispatchId::from("dp-rot"),
        }),
    );
    store
        .apply(CoreCommand::SetActiveRun {
            thread_id: bot_id.clone(),
            run_id: Some(RunId::from("run-bot")),
        })
        .unwrap();
    store
        .apply(CoreCommand::SnoozeThread {
            thread_id: bot_id.clone(),
            snoozed: true,
        })
        .unwrap();
    store
        .apply(CoreCommand::RequestGate {
            thread_id: bot_id.clone(),
            gate_id: "g-alpha".into(),
            question: "ok?".into(),
        })
        .unwrap();
    let (_, mut rx) = store.subscribe_deltas(SeqCursor(0));

    store
        .apply(CoreCommand::RecordTokenUsage {
            thread_id: bot_id.clone(),
            tokens_used: 100_000,
        })
        .unwrap();

    let events = drain_broadcast(&mut rx);
    let old_events: Vec<&TimelineEventBody> = events
        .iter()
        .filter(|e| e.thread_ref.thread_id == bot_id)
        .map(|e| &e.body)
        .collect();
    assert!(old_events.iter().any(|b| matches!(b, TimelineEventBody::ActiveRunChanged { run_id: None })));
    assert!(old_events.iter().any(|b| matches!(b, TimelineEventBody::SnoozedChanged { snoozed: false })));
    assert!(old_events.iter().any(|b| matches!(
        b,
        TimelineEventBody::GateResolved {
            gate_id,
            approved: false,
            answer: None
        } if gate_id == "g-alpha"
    )));
    assert!(old_events.iter().any(|b| matches!(b, TimelineEventBody::PinnedChanged { pinned: false })));
    assert!(old_events.iter().any(|b| matches!(b, TimelineEventBody::Settled)));
}

#[test]
fn try_load_events_after_propagates_corrupt_row_error() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("state.db");
    let store = StateStore::open(&db_path, EnvironmentId::local()).unwrap();
    let thread_id = ThreadId::from("wt-corrupt");
    let seq = create_worktree(&store, dir.path(), &thread_id, "feat/corrupt", None);

    let conn = Connection::open(&db_path).unwrap();
    conn.execute(
        "UPDATE events SET body_json = '{bad-json' WHERE seq = ?1",
        params![i64::try_from(seq.0).unwrap()],
    )
    .unwrap();

    let err = store
        .try_load_events_after(SeqCursor(0), MAX_DELTA_REPLAY_EVENTS)
        .unwrap_err();
    assert!(matches!(err, CoreError::Serde(_)));
    let (replayed, _rx) = store.subscribe_deltas(SeqCursor(0));
    assert!(replayed.is_empty());
}

#[test]
fn apply_pre_commit_rebuild_failure_rolls_back_sqlite_and_leaves_memory_unchanged() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("state.db");
    let store = StateStore::open(&db_path, EnvironmentId::local()).unwrap();
    let thread_id = ThreadId::from("wt-rollback");
    let created_seq = create_worktree(&store, dir.path(), &thread_id, "feat/rollback", None);

    let before_catalog = store.catalog_snapshot();
    let before_tail = store.history_page_snapshot(&thread_id, None).unwrap();
    let (_, mut rx) = store.subscribe_deltas(created_seq);

    let conn = Connection::open(&db_path).unwrap();
    conn.execute(
        "UPDATE events SET body_json = '{not-json' WHERE seq = ?1",
        params![i64::try_from(created_seq.0).unwrap()],
    )
    .unwrap();

    let err = store
        .apply(CoreCommand::AppendPrompt {
            thread_id: thread_id.clone(),
            text: "must roll back".into(),
            trigger_source: TriggerSource::Operator,
        })
        .unwrap_err();
    assert!(matches!(err, CoreError::Serde(_)));

    let event_count: i64 = conn
        .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
        .unwrap();
    assert_eq!(event_count, 1);
    assert!(Arc::ptr_eq(&store.catalog_snapshot(), &before_catalog));
    assert!(Arc::ptr_eq(
        &store.history_page_snapshot(&thread_id, None).unwrap(),
        &before_tail
    ));
    assert_eq!(store.summaries()[0].last_seq, created_seq);
    assert!(rx.try_recv().is_err());
}

#[test]
fn switch_thread_driver_updates_worktree_and_bot_and_rejects_group_room() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("state.db");
    let store = StateStore::open(&db_path, EnvironmentId::local()).unwrap();
    let wt = ThreadId::from("wt-drv");
    let bot = ThreadId::from("bot-drv");
    let room = ThreadId::from("room-drv");

    create_worktree(&store, dir.path(), &wt, "feat/drv", None);
    store
        .apply(CoreCommand::CreateThread {
            thread_id: bot.clone(),
            title: "bot".into(),
            kind: ThreadKind::BotSession {
                profile: "helper".into(),
                driver: DriverKind::ClaudeStreamJson {
                    binary: "claude".into(),
                },
                tokens_used: 0,
                handoff_at_tokens: 1000,
            },
            provenance: None,
            pinned: false,
        })
        .unwrap();
    store
        .apply(CoreCommand::CreateThread {
            thread_id: room.clone(),
            title: "room".into(),
            kind: ThreadKind::BotGroupRoom {
                participants: vec!["helper".into()],
                lead_bot: "helper".into(),
                max_bot_turns: 2,
            },
            provenance: None,
            pinned: false,
        })
        .unwrap();

    let next_driver = DriverKind::CodexAppServer {
        binary: "codex".into(),
    };
    let wt_seq = store
        .apply(CoreCommand::SwitchThreadDriver {
            thread_id: wt.clone(),
            driver: next_driver.clone(),
        })
        .unwrap();
    let bot_seq = store
        .apply(CoreCommand::SwitchThreadDriver {
            thread_id: bot.clone(),
            driver: next_driver.clone(),
        })
        .unwrap();
    let room_err = store
        .apply(CoreCommand::SwitchThreadDriver {
            thread_id: room,
            driver: next_driver.clone(),
        })
        .unwrap_err();
    assert!(matches!(room_err, CoreError::InvalidState(_)));

    let wt_events = store.try_load_events_after(SeqCursor(0), 20).unwrap();
    assert!(wt_events.iter().any(|e| {
        e.seq == wt_seq && e.body == TimelineEventBody::DriverSwitched { driver: next_driver.clone() }
    }));
    assert!(wt_events.iter().any(|e| {
        e.seq == bot_seq && e.body == TimelineEventBody::DriverSwitched { driver: next_driver.clone() }
    }));

    drop(store);
    let reopened = StateStore::open(&db_path, EnvironmentId::local()).unwrap();
    let page_payload = reopened.history_page_snapshot(&wt, None).unwrap();
    let page: TimelinePage = postcard::from_bytes(&page_payload.postcard_bytes).unwrap();
    assert!(page.events.iter().any(|e| {
        e.seq == wt_seq && e.body == TimelineEventBody::DriverSwitched { driver: next_driver.clone() }
    }));
}
