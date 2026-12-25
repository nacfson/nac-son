use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use nacson_daemon::{DaemonConfig, DaemonHandle};
use nacson_gpui::{
    DiffLayoutMode, DiffRowKind, DriverFamily, FontMode, InspectorController, LocalDaemonClient,
    NoticeSeverity, OpenCodePlexTheme, PopoutWindowRegistry, RequestGeneration, SidebarSections,
    SidebarState, SidebarView, TerminalGridAdapter, ThemePolarity, ThreadReferencePayload,
    TimelineController, UserThreadAction, WindowSubscription, align_hunk_lines,
    apply_mention_selection, copy_thread_reference, delta_affects_catalog_summary,
    extract_active_at_query, format_diff_stats, host_status_badge, kind_badge, project_group_label,
    resolve_at_query_with_prs, row_status_indicator, working_toggle_label,
};
use nacson_oracle::DeterministicReplayEnv;
use nacson_proto::{
    DiffFileEntry, DriverKind, EnvironmentId, Etag, GlobalThreadRef, MAX_INLINE_PATCH_BYTES,
    MAX_SUMMARY_WIRE_BYTES, PTY_RING_BUFFER_BYTES, ProjectId, RpcCommand, RpcError, RpcResponse,
    SeqCursor, ShelfBucket, ThreadId, ThreadKindTag, ThreadSummary, TimelineEvent,
    TimelineEventBody, TriggerSource, WorkerMail,
};
use serde_json::{Value, json};
use tokio::time::timeout;

pub async fn replay_gpui_controller_tape(tape: &Value) -> Value {
    let clock_ms = tape["clock_ms"].as_u64().unwrap_or(1_700_000_000_000) as i64;
    let initial_id = tape["initial_id"].as_u64().unwrap_or(1);
    let mut env = DeterministicReplayEnv::new(clock_ms, initial_id);

    match tape["kind"].as_str().expect("tape.kind must be string") {
        "catalog_partition" => replay_catalog_partition(tape, &mut env),
        "socket_reconnect_replay" => replay_socket_reconnect(tape, &mut env).await,
        "offline_fail_fast" => replay_offline_fail_fast(tape).await,
        "working_promotion" => replay_working_promotion(tape, &mut env).await,
        "mention_serialization" => replay_mention_serialization(tape),
        "utf8_plex_diff_pty" => replay_utf8_plex_diff_pty(tape),
        other => panic!("unsupported gpui tape kind: {other}"),
    }
}

fn parse_kind_tag(raw: &str) -> ThreadKindTag {
    match raw {
        "WorktreeAgent" => ThreadKindTag::WorktreeAgent,
        "BotSession" => ThreadKindTag::BotSession,
        "BotGroupRoom" => ThreadKindTag::BotGroupRoom,
        other => panic!("unknown ThreadKindTag: {other}"),
    }
}

fn parse_bucket(raw: &str) -> ShelfBucket {
    match raw {
        "Pinned" => ShelfBucket::Pinned,
        "ActiveNeedsAttention" => ShelfBucket::ActiveNeedsAttention,
        "Working" => ShelfBucket::Working,
        "Snoozed" => ShelfBucket::Snoozed,
        "Settled" => ShelfBucket::Settled,
        other => panic!("unknown ShelfBucket: {other}"),
    }
}

fn bucket_name(bucket: ShelfBucket) -> &'static str {
    match bucket {
        ShelfBucket::Pinned => "Pinned",
        ShelfBucket::ActiveNeedsAttention => "ActiveNeedsAttention",
        ShelfBucket::Working => "Working",
        ShelfBucket::Snoozed => "Snoozed",
        ShelfBucket::Settled => "Settled",
    }
}

fn row_kind_name(kind: DiffRowKind) -> &'static str {
    match kind {
        DiffRowKind::Context => "Context",
        DiffRowKind::Modified => "Modified",
        DiffRowKind::Added => "Added",
        DiffRowKind::Removed => "Removed",
    }
}

fn driver_name(driver: &DriverKind) -> &'static str {
    match driver {
        DriverKind::ClaudeStreamJson { .. } => "ClaudeStreamJson",
        DriverKind::Acp { .. } => "Acp",
        DriverKind::CodexAppServer { .. } => "CodexAppServer",
    }
}

fn parse_driver(value: &Value) -> DriverKind {
    match value["kind"].as_str().expect("driver.kind") {
        "ClaudeStreamJson" => DriverKind::ClaudeStreamJson {
            binary: value["binary"].as_str().unwrap_or("claude").to_owned(),
        },
        "Acp" => DriverKind::Acp {
            binary: value["binary"].as_str().unwrap_or("opencode").to_owned(),
            args: value["args"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .map(|v| v.as_str().unwrap().to_owned())
                        .collect()
                })
                .unwrap_or_default(),
        },
        "CodexAppServer" => DriverKind::CodexAppServer {
            binary: value["binary"].as_str().unwrap_or("codex").to_owned(),
        },
        other => panic!("unknown DriverKind: {other}"),
    }
}

pub fn parse_summary(item: &Value) -> ThreadSummary {
    let env_id = EnvironmentId::from(item["env"].as_str().expect("summary.env"));
    let thread_id = ThreadId::from(item["thread_id"].as_str().expect("summary.thread_id"));
    let diff_stats = item["diff_stats"].as_array().map(|pair| {
        (
            pair[0].as_u64().unwrap() as u32,
            pair[1].as_u64().unwrap() as u32,
        )
    });
    let parent_thread = item["parent_thread"].as_object().map(|p| {
        GlobalThreadRef::new(
            EnvironmentId::from(p["env"].as_str().unwrap()),
            ThreadId::from(p["thread_id"].as_str().unwrap()),
        )
    });
    let etag_hex = item["etag"].as_str().unwrap_or("aaaaaaaaaaaaaaaa");
    ThreadSummary::new_bounded(
        GlobalThreadRef::new(env_id, thread_id),
        item["title"].as_str().expect("summary.title").to_owned(),
        parse_kind_tag(item["kind"].as_str().expect("summary.kind")),
        item["project_id"].as_str().map(ProjectId::from),
        parse_bucket(item["bucket"].as_str().expect("summary.bucket")),
        item["unread"].as_bool().unwrap_or(false),
        item["needs_gate"].as_bool().unwrap_or(false),
        parent_thread,
        diff_stats,
        Etag::from_hash_hex(etag_hex),
        SeqCursor(item["last_seq"].as_u64().unwrap_or(0)),
    )
}

fn parse_summaries(value: &Value) -> Vec<ThreadSummary> {
    value
        .as_array()
        .expect("summaries must be array")
        .iter()
        .map(parse_summary)
        .collect()
}

fn refs_json(rows: &[ThreadSummary]) -> Vec<String> {
    rows.iter().map(|s| s.thread_ref.to_string()).collect()
}

fn section_snapshot_json(sections: &SidebarSections, state: &SidebarState) -> Value {
    let mut settled_by_project = serde_json::Map::new();
    for (proj, rows) in &sections.settled_by_project {
        settled_by_project.insert(
            project_group_label(proj.as_ref()).to_owned(),
            json!(refs_json(rows)),
        );
    }
    let needs_meta: Vec<Value> = sections
        .needs_you
        .iter()
        .map(|row| {
            json!({
                "ref": row.thread_ref.to_string(),
                "badge": kind_badge(row.kind),
                "status": row_status_indicator(row),
                "diff": format_diff_stats(row.diff_stats),
            })
        })
        .collect();
    json!({
        "environments": sections
            .environments
            .iter()
            .map(EnvironmentId::as_str)
            .collect::<Vec<_>>(),
        "pinned": refs_json(&sections.pinned),
        "needs_you": refs_json(&sections.needs_you),
        "needs_you_meta": needs_meta,
        "needs_you_total": sections.needs_you_total,
        "needs_other": sections.needs_you_total.saturating_sub(sections.needs_you.len()),
        "working_count": sections.working.len(),
        "working_toggle": working_toggle_label(sections.working.len(), state.working_expanded),
        "visible_working": refs_json(sections.visible_working_rows(state)),
        "snoozed": refs_json(&sections.snoozed),
        "settled_by_project": settled_by_project,
    })
}

fn replay_catalog_partition(tape: &Value, env: &mut DeterministicReplayEnv) -> Value {
    let summaries = parse_summaries(&tape["summaries"]);
    let all_within_wire_budget = summaries
        .iter()
        .all(|s| s.to_bounded_postcard().is_ok_and(|b| b.len() <= MAX_SUMMARY_WIRE_BYTES));

    let mut state = SidebarState::default();
    let unfiltered = SidebarSections::partition(&summaries, state.host_filter.as_ref());
    let unfiltered_json = section_snapshot_json(&unfiltered, &state);

    let filter_env = EnvironmentId::from(tape["host_filter"].as_str().expect("host_filter"));
    state.set_host_filter(Some(filter_env));
    let filtered_collapsed = SidebarSections::partition(&summaries, state.host_filter.as_ref());
    let filtered_collapsed_json = section_snapshot_json(&filtered_collapsed, &state);

    state.toggle_working_expanded();
    let filtered_expanded = SidebarSections::partition(&summaries, state.host_filter.as_ref());
    let filtered_expanded_json = section_snapshot_json(&filtered_expanded, &state);

    let replay_token = env.next_deterministic_id("paint");
    json!({
        "replay_id": replay_token,
        "all_within_wire_budget": all_within_wire_budget,
        "unfiltered_collapsed": unfiltered_json,
        "filtered_collapsed": filtered_collapsed_json,
        "filtered_expanded": filtered_expanded_json,
    })
}

fn daemon_cfg(dir: &tempfile::TempDir, env_id: &str) -> DaemonConfig {
    DaemonConfig {
        state_dir: dir.path().join(format!("state-{env_id}")),
        socket_path: dir.path().join(format!("{env_id}.sock")),
        loopback_port: 0,
        environment_id: EnvironmentId::from(env_id),
    }
}

async fn recv_delta_within(sub: &mut WindowSubscription, secs: u64) -> TimelineEvent {
    timeout(Duration::from_secs(secs), sub.recv())
        .await
        .expect("timed out waiting for delta event")
        .expect("delta stream closed unexpectedly")
}

async fn replay_socket_reconnect(tape: &Value, env: &mut DeterministicReplayEnv) -> Value {
    let dir = tempfile::tempdir().unwrap();
    let thread_id_str = tape["thread_id"].as_str().expect("thread_id");
    let branch = tape["branch"].as_str().expect("branch");
    let prompt_before = tape["prompt_before_drop"].as_str().expect("prompt_before_drop");
    let prompt_after = tape["prompt_after_restart"].as_str().expect("prompt_after_restart");
    let switch_driver = parse_driver(&tape["switch_driver"]);

    let cfg = daemon_cfg(&dir, "local");
    let socket_path = cfg.socket_path.clone();
    let daemon1 = DaemonHandle::start(cfg.clone()).await.unwrap();
    daemon1
        .create_test_thread(thread_id_str, branch)
        .await
        .unwrap();

    let client = LocalDaemonClient::connect(socket_path).await.unwrap();
    let mut primary = client.subscribe_window();
    let mut registry = PopoutWindowRegistry::new(Arc::clone(&client));
    let thread_ref = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from(thread_id_str));
    let surviving_popout_id = registry.register_test_popout(thread_ref.clone());
    let closing_popout_id = registry.register_test_popout(thread_ref.clone());
    let subscribers_with_popouts = client.active_subscriber_count();

    let cat1 = client.fetch_catalog().await.unwrap();
    let cat2 = client.fetch_catalog().await.unwrap();
    let catalog_etag_reused = Arc::ptr_eq(&cat1, &cat2);

    let page1 = client.fetch_thread_page(&thread_ref).await.unwrap();
    let page2 = client.fetch_thread_page(&thread_ref).await.unwrap();
    let history_etag_reused_initial = Arc::ptr_eq(&page1, &page2);

    let prompt1_seq = match client
        .send_command(
            &EnvironmentId::local(),
            RpcCommand::AppendPrompt {
                thread_ref: thread_ref.clone(),
                text: prompt_before.to_owned(),
                trigger_source: TriggerSource::Operator,
            },
        )
        .await
        .unwrap()
    {
        RpcResponse::Ack { seq } => seq,
        other => panic!("expected Ack, got {other:?}"),
    };

    let ev_p1 = recv_delta_within(&mut primary, 3).await;
    let ev_surv1 =
        recv_delta_within(registry.subscription_mut(surviving_popout_id).unwrap(), 3).await;
    let ev_close1 =
        recv_delta_within(registry.subscription_mut(closing_popout_id).unwrap(), 3).await;
    let popouts_received_same_seq =
        ev_p1.seq == prompt1_seq && ev_surv1.seq == prompt1_seq && ev_close1.seq == prompt1_seq;

    let page3 = client.fetch_thread_page(&thread_ref).await.unwrap();
    let page4 = client.fetch_thread_page(&thread_ref).await.unwrap();
    let history_refreshed_after_append = !Arc::ptr_eq(&page1, &page3) && page3.events.len() == 2;
    let history_etag_reused_after_append = Arc::ptr_eq(&page3, &page4);

    let closed = registry.close_popout(closing_popout_id);
    let subscribers_after_popout_close = client.active_subscriber_count();
    let active_popouts_after_close = registry.active_popout_count();

    daemon1.shutdown().await;
    tokio::time::sleep(Duration::from_millis(60)).await;

    let daemon2 = DaemonHandle::start(cfg).await.unwrap();
    let prompt2_seq = match client
        .send_command(
            &EnvironmentId::local(),
            RpcCommand::AppendPrompt {
                thread_ref: thread_ref.clone(),
                text: prompt_after.to_owned(),
                trigger_source: TriggerSource::Operator,
            },
        )
        .await
        .unwrap()
    {
        RpcResponse::Ack { seq } => seq,
        other => panic!("expected Ack, got {other:?}"),
    };
    let switch_seq = match client
        .send_command(
            &EnvironmentId::local(),
            RpcCommand::SwitchThreadDriver {
                thread_ref: thread_ref.clone(),
                driver: switch_driver.clone(),
            },
        )
        .await
        .unwrap()
    {
        RpcResponse::Ack { seq } => seq,
        other => panic!("expected Ack, got {other:?}"),
    };

    let mut seen_seqs = HashSet::from([ev_p1.seq]);
    let ev_p2 = recv_delta_within(&mut primary, 5).await;
    let ev_p3 = recv_delta_within(&mut primary, 5).await;
    let surviving_sub = registry.subscription_mut(surviving_popout_id).unwrap();
    let ev_surv2 = recv_delta_within(surviving_sub, 5).await;
    let ev_surv3 = recv_delta_within(surviving_sub, 5).await;
    let primary_connected_after_reconnect = primary.is_connected();
    let surviving_popout_received_reconnect =
        ev_surv2.seq == prompt2_seq && ev_surv3.seq == switch_seq;
    let unique_reconnect_seqs =
        seen_seqs.insert(ev_p2.seq) && seen_seqs.insert(ev_p3.seq);
    let exact_reconnect_seqs = ev_p2.seq == prompt2_seq && ev_p3.seq == switch_seq;
    let extra_after_reconnect = timeout(Duration::from_millis(200), primary.recv())
        .await
        .is_ok();

    let mut ctrl = TimelineController::new(
        Arc::clone(&client),
        thread_ref.clone(),
        DriverKind::ClaudeStreamJson {
            binary: "claude".to_owned(),
        },
    );
    ctrl.apply_page(&page3);
    for seq_val in tape["duplicate_replay_seqs"].as_array().unwrap() {
        let seq = SeqCursor(seq_val.as_u64().unwrap());
        let body = if seq == ev_p3.seq {
            ev_p3.body.clone()
        } else {
            TimelineEventBody::AssistantDelta {
                text: format!("delta-{}", seq.0),
            }
        };
        ctrl.apply_event(TimelineEvent {
            seq,
            thread_ref: thread_ref.clone(),
            timestamp_ms: env.now_ms(),
            body,
        });
    }
    ctrl.apply_event(ev_p2.clone());
    ctrl.apply_event(ev_p3.clone());
    ctrl.apply_event(ev_p2);

    let deduped_seqs: Vec<u64> = ctrl.events().iter().map(|e| e.seq.0).collect();
    let final_driver = driver_name(ctrl.current_driver());

    client.shutdown();
    daemon2.shutdown().await;

    json!({
        "subscribers_with_popouts": subscribers_with_popouts,
        "popout_closed": closed,
        "subscribers_after_popout_close": subscribers_after_popout_close,
        "active_popouts_after_close": active_popouts_after_close,
        "catalog_etag_reused": catalog_etag_reused,
        "history_etag_reused_initial": history_etag_reused_initial,
        "popouts_received_same_seq": popouts_received_same_seq,
        "history_refreshed_after_append": history_refreshed_after_append,
        "history_etag_reused_after_append": history_etag_reused_after_append,
        "primary_connected_after_reconnect": primary_connected_after_reconnect,
        "surviving_popout_received_reconnect": surviving_popout_received_reconnect,
        "unique_reconnect_seqs": unique_reconnect_seqs,
        "exact_reconnect_seqs": exact_reconnect_seqs,
        "extra_after_reconnect": extra_after_reconnect,
        "deduped_seqs": deduped_seqs,
        "final_driver": final_driver,
    })
}

async fn replay_offline_fail_fast(tape: &Value) -> Value {
    let offline_host = EnvironmentId::from(tape["offline_host"].as_str().expect("offline_host"));
    let initial_driver = parse_driver(&tape["initial_driver"]);
    let target_driver = parse_driver(&tape["target_driver"]);
    let gate_id = tape["gate_id"].as_str().expect("gate_id");
    let summaries = parse_summaries(&tape["cached_summaries"]);

    let mut offline_set = BTreeSet::new();
    offline_set.insert(offline_host.clone());
    let sidebar = SidebarView::new(OpenCodePlexTheme::default())
        .with_summaries(summaries)
        .with_offline_environments(offline_set);
    let remote_badge = host_status_badge(&offline_host, sidebar.offline_environments());
    let local_badge = host_status_badge(&EnvironmentId::local(), sidebar.offline_environments());
    let cached_summary_count = sidebar.sections().needs_you_total + sidebar.sections().working.len();

    let mut ctrl = TimelineController::new_with_offline_host(offline_host.clone(), initial_driver.clone());
    ctrl.apply_event(TimelineEvent {
        seq: SeqCursor(1),
        thread_ref: ctrl.thread_ref().clone(),
        timestamp_ms: 1_700_000_000_000,
        body: TimelineEventBody::GateRequested {
            gate_id: gate_id.to_owned(),
            question: "Deploy canary?".to_owned(),
        },
    });

    let actions = vec![
        (
            "switch_driver",
            UserThreadAction::SwitchDriver(target_driver),
        ),
        (
            "approve_gate",
            UserThreadAction::ApproveGate {
                gate_id: gate_id.to_owned(),
                answer: Some("approved".to_owned()),
            },
        ),
        ("set_pinned", UserThreadAction::SetPinned(true)),
        (
            "send_prompt",
            UserThreadAction::SendPrompt {
                text: "continue".to_owned(),
                mentions: Vec::new(),
            },
        ),
        (
            "commit",
            UserThreadAction::Commit {
                message: "wip".to_owned(),
            },
        ),
    ];

    let mut rejected = serde_json::Map::new();
    for (name, action) in actions {
        let err = ctrl
            .submit_action(action)
            .await
            .expect_err("offline host must reject write immediately");
        rejected.insert(
            name.to_owned(),
            json!({
                "severity": match err.severity {
                    NoticeSeverity::Error => "Error",
                    NoticeSeverity::Warning => "Warning",
                    NoticeSeverity::Info => "Info",
                },
                "offline_env": err.offline_environment.as_ref().map(EnvironmentId::as_str),
                "mentions_no_retry": err.message.contains("no retry queued"),
            }),
        );
    }

    let dir = tempfile::tempdir().unwrap();
    let local_daemon = DaemonHandle::start(daemon_cfg(&dir, "local")).await.unwrap();
    let remote_daemon = DaemonHandle::start(daemon_cfg(&dir, offline_host.as_str()))
        .await
        .unwrap();
    let pair_token = remote_daemon.issue_pair_token();
    local_daemon
        .attach_loopback_peer(
            offline_host.clone(),
            remote_daemon.loopback_port(),
            &pair_token,
        )
        .await
        .unwrap();
    local_daemon.set_peer_online(&offline_host, false);

    let client = LocalDaemonClient::connect(local_daemon.socket_path().to_path_buf())
        .await
        .unwrap();
    let daemon_err = client
        .send_command(
            &offline_host,
            RpcCommand::SwitchThreadDriver {
                thread_ref: GlobalThreadRef::new(offline_host.clone(), ThreadId::from("wt-remote")),
                driver: parse_driver(&tape["target_driver"]),
            },
        )
        .await
        .expect_err("offline peer command must fail fast at daemon");
    let daemon_offline_env = match daemon_err {
        RpcError::EnvironmentOffline { environment_id } => environment_id.as_str().to_owned(),
        other => panic!("expected EnvironmentOffline, got {other:?}"),
    };

    client.shutdown();
    local_daemon.shutdown().await;
    remote_daemon.shutdown().await;

    json!({
        "remote_badge": remote_badge,
        "local_badge": local_badge,
        "cached_summary_count": cached_summary_count,
        "events_still_readable": ctrl.events().len(),
        "rejected": rejected,
        "driver_after_rollback": driver_name(ctrl.current_driver()),
        "codex_profile_after_rollback": driver_name(&ctrl.driver_for_family(DriverFamily::Codex)),
        "pending_gates_after_rollback": ctrl.pending_gate_ids(),
        "pinned_after_rollback": ctrl.is_pinned(),
        "active_notice_offline_env": ctrl
            .active_notice()
            .and_then(|n| n.offline_environment.as_ref())
            .map(EnvironmentId::as_str),
        "daemon_offline_env": daemon_offline_env,
    })
}

async fn replay_working_promotion(tape: &Value, env: &mut DeterministicReplayEnv) -> Value {
    let mut summaries = parse_summaries(&tape["initial_summaries"]);
    let mut state = SidebarState::default();
    let initial = SidebarSections::partition(&summaries, None);
    let initial_visible_working = refs_json(initial.visible_working_rows(&state));
    let initial_working_count = initial.working.len();
    let initial_needs_you_total = initial.needs_you_total;

    let quiet_ticks = [
        TimelineEventBody::AssistantDelta {
            text: "working".to_owned(),
        },
        TimelineEventBody::TokenUsageRecorded { tokens_used: 4_096 },
    ];
    let quiet_affects_catalog: Vec<bool> = quiet_ticks
        .iter()
        .map(delta_affects_catalog_summary)
        .collect();

    let promoted_events = [
        (
            "gate_requested",
            TimelineEventBody::GateRequested {
                gate_id: "g-1".to_owned(),
                question: "Allow write?".to_owned(),
            },
        ),
        (
            "worker_failed",
            TimelineEventBody::WorkerMailReceived {
                mail: WorkerMail::WorkerFailed {
                    child: GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-fail")),
                    reason: "boom".to_owned(),
                },
            },
        ),
        (
            "decision_gate_mail",
            TimelineEventBody::WorkerMailReceived {
                mail: WorkerMail::DecisionGateRequested {
                    child: GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-gate")),
                    gate_id: "g-2".to_owned(),
                    question: "Pick option".to_owned(),
                },
            },
        ),
        (
            "bucket_changed",
            TimelineEventBody::BucketChanged {
                bucket: ShelfBucket::ActiveNeedsAttention,
            },
        ),
    ];
    let mut promotion_affects_catalog = serde_json::Map::new();
    for (label, body) in promoted_events {
        promotion_affects_catalog.insert(
            label.to_owned(),
            json!(delta_affects_catalog_summary(&body)),
        );
    }

    let dir = tempfile::tempdir().unwrap();
    let daemon = DaemonHandle::start(daemon_cfg(&dir, "local")).await.unwrap();
    daemon
        .create_test_thread("wt-fail", "feat/fail")
        .await
        .unwrap();
    daemon
        .create_test_thread("wt-gate", "feat/gate")
        .await
        .unwrap();
    daemon
        .create_test_thread("wt-done", "feat/done")
        .await
        .unwrap();

    let client = LocalDaemonClient::connect(daemon.socket_path().to_path_buf())
        .await
        .unwrap();

    client
        .send_command(
            &EnvironmentId::local(),
            RpcCommand::DeliverWorkerMail {
                mail: WorkerMail::WorkerFailed {
                    child: GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-fail")),
                    reason: "build failed".to_owned(),
                },
            },
        )
        .await
        .unwrap();
    client
        .send_command(
            &EnvironmentId::local(),
            RpcCommand::DeliverWorkerMail {
                mail: WorkerMail::DecisionGateRequested {
                    child: GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-gate")),
                    gate_id: "gate-remote-1".to_owned(),
                    question: "Proceed with migration?".to_owned(),
                },
            },
        )
        .await
        .unwrap();
    client
        .send_command(
            &EnvironmentId::local(),
            RpcCommand::DeliverWorkerMail {
                mail: WorkerMail::WorkerDone {
                    child: GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-done")),
                    diff_added: 12,
                    diff_removed: 3,
                    summary: "ready".to_owned(),
                },
            },
        )
        .await
        .unwrap();

    let daemon_catalog = client.fetch_catalog().await.unwrap();
    let daemon_sections = SidebarSections::partition(&daemon_catalog, None);
    let mut daemon_buckets = BTreeMap::new();
    for s in daemon_catalog.iter() {
        daemon_buckets.insert(
            s.thread_ref.to_string(),
            json!({
                "bucket": bucket_name(s.bucket),
                "needs_gate": s.needs_gate,
                "unread": s.unread,
            }),
        );
    }

    let wt_gate_ref = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-gate"));
    let wt_gate_page = client.fetch_thread_page(&wt_gate_ref).await.unwrap();
    let mut wt_gate_ctrl = TimelineController::new(
        Arc::clone(&client),
        wt_gate_ref,
        DriverKind::ClaudeStreamJson {
            binary: "claude".to_owned(),
        },
    );
    wt_gate_ctrl.apply_page(&wt_gate_page);
    let wt_gate_pending_gates: Vec<String> = wt_gate_ctrl
        .pending_gate_ids()
        .into_iter()
        .map(str::to_owned)
        .collect();

    let mut req_gen = RequestGeneration::new();
    let gen_old = req_gen.advance();
    let gen_new = req_gen.advance();
    let stale_rejected = !req_gen.is_current(gen_old) && req_gen.is_current(gen_new);

    for s in &mut summaries {
        if s.thread_ref.thread_id.as_str() == tape["promote_gate_thread"].as_str().unwrap() {
            s.bucket = ShelfBucket::ActiveNeedsAttention;
            s.needs_gate = true;
            s.unread = true;
            s.last_seq = SeqCursor(env.now_ms() as u64 % 1000 + 20);
        }
    }
    let after_promotion = SidebarSections::partition(&summaries, None);
    state.toggle_working_expanded();

    client.shutdown();
    daemon.shutdown().await;

    json!({
        "initial_working_count": initial_working_count,
        "initial_visible_working": initial_visible_working,
        "initial_needs_you_total": initial_needs_you_total,
        "quiet_affects_catalog": quiet_affects_catalog,
        "promotion_affects_catalog": promotion_affects_catalog,
        "daemon_needs_you_order": refs_json(&daemon_sections.needs_you),
        "daemon_buckets": daemon_buckets,
        "wt_gate_pending_gates": wt_gate_pending_gates,
        "after_promotion_working_count": after_promotion.working.len(),
        "after_promotion_needs_you_total": after_promotion.needs_you_total,
        "after_promotion_needs_you_order": refs_json(&after_promotion.needs_you),
        "stale_request_generation_rejected": stale_rejected,
    })
}

fn replay_mention_serialization(tape: &Value) -> Value {
    let summaries = parse_summaries(&tape["summaries"]);
    let mut pr_urls = HashMap::new();
    if let Some(map) = tape["pr_urls"].as_object() {
        for (raw_ref, url) in map {
            let (env_s, tid_s) = raw_ref.split_once(':').expect("env:thread_id");
            pr_urls.insert(
                GlobalThreadRef::new(EnvironmentId::from(env_s), ThreadId::from(tid_s)),
                url.as_str().unwrap().to_owned(),
            );
        }
    }

    let email_ignored = extract_active_at_query(tape["email_sample"].as_str().unwrap()).is_none();
    let composer = tape["composer_input"].as_str().unwrap();
    let active_query = extract_active_at_query(composer).expect("active @ query");
    let candidates = resolve_at_query_with_prs(active_query, &summaries, &pr_urls);
    let selected_handle = candidates[0].handle.clone();
    let replaced_composer = apply_mention_selection(composer, &selected_handle);

    let all_candidates = resolve_at_query_with_prs("", &summaries, &pr_urls);
    let payload_from_first = ThreadReferencePayload::from_candidate(&all_candidates[0]).to_json_value();
    let grouped: Vec<Value> = ThreadReferencePayload::group_by_environment(&all_candidates)
        .into_iter()
        .map(|p| p.to_json_value())
        .collect();

    let mut copied_references = BTreeMap::new();
    for cand in &all_candidates {
        copied_references.insert(cand.thread_ref.to_string(), copy_thread_reference(cand));
    }

    json!({
        "email_ignored": email_ignored,
        "active_query": active_query,
        "resolved_handles": candidates.iter().map(|c| c.handle.clone()).collect::<Vec<_>>(),
        "replaced_composer": replaced_composer,
        "first_payload": payload_from_first,
        "grouped_payloads": grouped,
        "copied_references": copied_references,
    })
}

fn replay_utf8_plex_diff_pty(tape: &Value) -> Value {
    let paper = OpenCodePlexTheme::new(ThemePolarity::Paper, FontMode::PlexSeries);
    let charcoal_mono = OpenCodePlexTheme::new(ThemePolarity::Charcoal, FontMode::PurePlexMono);

    let hangul_unit = tape["hangul_unit"].as_str().unwrap();
    let emoji_unit = tape["emoji_unit"].as_str().unwrap();
    let hangul_summary = ThreadSummary::new_bounded(
        GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("th-kr")),
        hangul_unit.repeat(80),
        ThreadKindTag::BotSession,
        Some(ProjectId::from("nac-son")),
        ShelfBucket::Pinned,
        false,
        false,
        None,
        None,
        Etag::from_hash_hex(&"1".repeat(64)),
        SeqCursor(1),
    );
    let emoji_summary = ThreadSummary::new_bounded(
        GlobalThreadRef::new(EnvironmentId::from("zotDebian"), ThreadId::from("th-emoji")),
        emoji_unit.repeat(80),
        ThreadKindTag::BotGroupRoom,
        None,
        ShelfBucket::Working,
        false,
        false,
        None,
        Some((4, 2)),
        Etag::from_hash_hex(&"2".repeat(64)),
        SeqCursor(2),
    );
    let hangul_bytes = hangul_summary.to_bounded_postcard().unwrap();
    let emoji_bytes = emoji_summary.to_bounded_postcard().unwrap();
    let hangul_rt: ThreadSummary = postcard::from_bytes(&hangul_bytes).unwrap();
    let emoji_rt: ThreadSummary = postcard::from_bytes(&emoji_bytes).unwrap();

    let patch = tape["diff_patch"].as_str().unwrap();
    let unified = align_hunk_lines(patch, DiffLayoutMode::Unified);
    let split = align_hunk_lines(patch, DiffLayoutMode::SideBySide);

    let capped_len = MAX_INLINE_PATCH_BYTES;
    let expanded_patch = format!(
        "@@ -1,1 +1,1 @@\n-{}\n+{}\n",
        "a".repeat((capped_len - 20) / 2),
        "b".repeat((capped_len - 20) / 2),
    );
    assert_eq!(expanded_patch.len(), MAX_INLINE_PATCH_BYTES);
    let dummy_client = LocalDaemonClient::disconnected(std::path::PathBuf::from("/nonexistent/nacsond.sock"));
    let mut insp = InspectorController::new(
        dummy_client,
        GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("th-diff")),
    );
    let capped_entry = DiffFileEntry {
        path: "large.txt".to_owned(),
        added: 1,
        removed: 1,
        capped: true,
        binary: false,
        byte_len: MAX_INLINE_PATCH_BYTES as u64,
        patch: None,
    };
    insp.apply_diff_snapshot(vec![capped_entry.clone()]);
    insp.apply_expanded_file_patch("large.txt", expanded_patch)
        .unwrap();
    let expanded_state = insp.selected_file_state().unwrap();
    let expanded_ok = !expanded_state.entry.capped
        && expanded_state.entry.byte_len == MAX_INLINE_PATCH_BYTES as u64;
    insp.apply_diff_snapshot(vec![capped_entry]);
    let preserved_after_capped_refresh = insp
        .selected_file_state()
        .is_some_and(|f| !f.entry.capped && f.reused_from_previous);

    let mut term = TerminalGridAdapter::new(40, 6);
    let pty_line = tape["pty_line"].as_str().unwrap();
    term.feed_bytes(pty_line.as_bytes());
    let first_visible = term.visible_lines()[0].clone();
    let (drained_partial, still_dirty) = term.complete_rendered_frame(4);
    let remaining_after_partial = term.pending_replenish_bytes();
    let (drained_rest, dirty_after_full) = term.complete_rendered_frame(remaining_after_partial);

    let flood_chunk = vec![b'X'; 64 * 1024];
    for _ in 0..(5 * 1024 * 1024 / flood_chunk.len()) {
        term.feed_bytes(&flood_chunk);
    }
    let flood_within_budget = term.scrollback_bytes_estimate() <= PTY_RING_BUFFER_BYTES;

    json!({
        "paper_theme": {
            "canvas_hex": format!("{:#08x}", paper.canvas_rgb),
            "primary_hex": format!("{:#08x}", paper.primary_rgb),
            "radius_px": paper.radius_px,
            "chrome_chain": paper.chrome_font().fallback_chain(),
            "prose_chain": paper.prose_font().fallback_chain(),
            "callout_chain": paper.callout_font().fallback_chain(),
            "fallback_cjk_only": paper.chrome_font().resolve_available(&["IBM Plex Sans KR"]),
            "fallback_none": paper.chrome_font().resolve_available(&["Other"]),
        },
        "charcoal_pure_mono": {
            "canvas_hex": format!("{:#08x}", charcoal_mono.canvas_rgb),
            "prose_primary": charcoal_mono.prose_font().primary,
            "callout_primary": charcoal_mono.callout_font().primary,
        },
        "font_clamps": {
            "small": OpenCodePlexTheme::clamp_font_px(9.5),
            "zero": OpenCodePlexTheme::clamp_font_px(0.0),
            "negative": OpenCodePlexTheme::clamp_font_px(-4.0),
            "nan": OpenCodePlexTheme::clamp_font_px(f32::NAN),
            "inf": OpenCodePlexTheme::clamp_font_px(f32::INFINITY),
            "normal": OpenCodePlexTheme::clamp_font_px(14.5),
        },
        "summary_bounds": {
            "hangul_within_512": hangul_bytes.len() <= MAX_SUMMARY_WIRE_BYTES,
            "hangul_roundtrip_ok": hangul_rt == hangul_summary,
            "emoji_within_512": emoji_bytes.len() <= MAX_SUMMARY_WIRE_BYTES,
            "emoji_roundtrip_ok": emoji_rt == emoji_summary,
            "emoji_preserves_zwj_prefix": emoji_summary.title.starts_with(emoji_unit),
        },
        "diff": {
            "unified_kinds": unified.iter().map(|r| row_kind_name(r.kind)).collect::<Vec<_>>(),
            "split_kinds": split.iter().map(|r| row_kind_name(r.kind)).collect::<Vec<_>>(),
            "horizontal_rule_preserved": unified.iter().any(|r| r.left_text.as_deref() == Some("----")),
            "expanded_256k_ok": expanded_ok,
            "preserved_after_capped_refresh": preserved_after_capped_refresh,
        },
        "pty": {
            "first_visible": first_visible,
            "drained_partial": drained_partial,
            "still_dirty_after_partial": still_dirty,
            "remaining_after_partial": remaining_after_partial,
            "drained_rest": drained_rest,
            "dirty_after_full": dirty_after_full,
            "flood_within_1mib": flood_within_budget,
        },
    })
}
