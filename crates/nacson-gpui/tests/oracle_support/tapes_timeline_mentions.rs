use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use nacson_daemon::DaemonHandle;
use nacson_gpui::{
    DriverFamily, LocalDaemonClient, NoticeSeverity, OpenCodePlexTheme, RequestGeneration,
    SidebarSections, SidebarState, SidebarView, ThreadReferencePayload, TimelineController,
    UserThreadAction, apply_mention_selection, copy_thread_reference,
    delta_affects_catalog_summary, extract_active_at_query, host_status_badge,
    resolve_at_query_with_prs,
};
use nacson_oracle::DeterministicReplayEnv;
use nacson_proto::{
    DriverKind, EnvironmentId, GlobalThreadRef, RpcCommand, RpcError, SeqCursor, ThreadId,
    TimelineEvent, TimelineEventBody,
};
use serde_json::{Value, json};

use super::{
    bucket_name, daemon_cfg, driver_name, parse_driver, parse_event_body, parse_summaries,
    parse_worker_mail, refs_json,
};

fn parse_action(value: &Value, gate_id: &str) -> (String, UserThreadAction) {
    let name = value["name"].as_str().expect("action.name").to_owned();
    let action = match value["kind"].as_str().expect("action.kind") {
        "switch_driver" => UserThreadAction::SwitchDriver(parse_driver(&value["driver"])),
        "approve_gate" => UserThreadAction::ApproveGate {
            gate_id: value["gate_id"].as_str().unwrap_or(gate_id).to_owned(),
            answer: value["answer"].as_str().map(str::to_owned),
        },
        "set_pinned" => UserThreadAction::SetPinned(value["pinned"].as_bool().unwrap_or(true)),
        "send_prompt" => UserThreadAction::SendPrompt {
            text: value["text"].as_str().expect("prompt.text").to_owned(),
            mentions: Vec::new(),
        },
        "commit" => UserThreadAction::Commit {
            message: value["message"].as_str().expect("commit.message").to_owned(),
        },
        other => panic!("unknown action kind: {other}"),
    };
    (name, action)
}

pub(super) async fn replay_offline_fail_fast(
    tape: &Value,
    env: &mut DeterministicReplayEnv,
) -> Value {
    let offline_host = EnvironmentId::from(tape["offline_host"].as_str().expect("offline_host"));
    let target_thread_id = ThreadId::from(
        tape["target_thread_id"]
            .as_str()
            .expect("target_thread_id"),
    );
    let initial_driver = parse_driver(&tape["initial_driver"]);
    let target_driver = parse_driver(&tape["target_driver"]);
    let gate_id = tape["gate_id"].as_str().expect("gate_id");
    let gate_question = tape["gate_question"].as_str().expect("gate_question");
    let summaries = parse_summaries(&tape["cached_summaries"]);

    let mut offline_set = BTreeSet::new();
    offline_set.insert(offline_host.clone());
    let sidebar = SidebarView::new(OpenCodePlexTheme::default())
        .with_summaries(summaries)
        .with_offline_environments(offline_set);
    let remote_badge = host_status_badge(&offline_host, sidebar.offline_environments());
    let local_badge = host_status_badge(&EnvironmentId::local(), sidebar.offline_environments());
    let cached_summary_count =
        sidebar.sections().needs_you_total + sidebar.sections().working.len();

    let mut ctrl =
        TimelineController::new_with_offline_host(offline_host.clone(), initial_driver.clone());
    ctrl.apply_event(TimelineEvent {
        seq: SeqCursor(1),
        thread_ref: ctrl.thread_ref().clone(),
        timestamp_ms: env.now_ms(),
        body: TimelineEventBody::GateRequested {
            gate_id: gate_id.to_owned(),
            question: gate_question.to_owned(),
        },
    });

    let mut rejected = serde_json::Map::new();
    for raw_action in tape["actions"].as_array().expect("tape.actions") {
        let (name, action) = parse_action(raw_action, gate_id);
        let err = ctrl
            .submit_action(action)
            .await
            .expect_err("offline host must reject write immediately");
        rejected.insert(
            name,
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
    let local_daemon = DaemonHandle::start(daemon_cfg(&dir, "local"))
        .await
        .unwrap();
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
                thread_ref: GlobalThreadRef::new(offline_host.clone(), target_thread_id),
                driver: target_driver,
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

pub(super) async fn replay_working_promotion(
    tape: &Value,
    env: &mut DeterministicReplayEnv,
) -> Value {
    let dir = tempfile::tempdir().unwrap();
    let daemon = DaemonHandle::start(daemon_cfg(&dir, "local"))
        .await
        .unwrap();

    for thread in tape["daemon_threads"].as_array().expect("daemon_threads") {
        let tid = thread["thread_id"].as_str().expect("thread_id");
        let branch = thread["branch"].as_str().expect("branch");
        let run_id = thread["run_id"].as_str().expect("run_id");
        daemon.create_test_thread(tid, branch).await.unwrap();
        daemon.set_test_active_run(tid, Some(run_id)).unwrap();
    }

    let client = LocalDaemonClient::connect(daemon.socket_path().to_path_buf())
        .await
        .unwrap();

    let mut state = SidebarState::default();
    let initial_catalog = client.fetch_catalog().await.unwrap();
    let initial_sections = SidebarSections::partition(&initial_catalog, None);
    let initial_working_count = initial_sections.working.len();
    let initial_visible_working = refs_json(initial_sections.visible_working_rows(&state));
    let initial_needs_you_total = initial_sections.needs_you_total;

    let quiet_thread_id = tape["quiet_thread_id"].as_str().expect("quiet_thread_id");
    let quiet_ref = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from(quiet_thread_id));
    let mut quiet_ctrl = TimelineController::new(
        Arc::clone(&client),
        quiet_ref.clone(),
        DriverKind::ClaudeStreamJson {
            binary: "claude".to_owned(),
        },
    );
    let mut quiet_affects_catalog = Vec::new();
    for (idx, raw_event) in tape["quiet_ticks"]
        .as_array()
        .expect("quiet_ticks")
        .iter()
        .enumerate()
    {
        let body = parse_event_body(raw_event);
        quiet_affects_catalog.push(delta_affects_catalog_summary(&body));
        quiet_ctrl.apply_event(TimelineEvent {
            seq: SeqCursor(100 + idx as u64),
            thread_ref: quiet_ref.clone(),
            timestamp_ms: env.now_ms(),
            body,
        });
    }
    let after_quiet_catalog = client.fetch_catalog().await.unwrap();
    let after_quiet_sections = SidebarSections::partition(&after_quiet_catalog, None);

    let mut promotion_affects_catalog = serde_json::Map::new();
    for item in tape["promoted_events"].as_array().expect("promoted_events") {
        let label = item["label"].as_str().expect("event.label");
        let body = parse_event_body(&item["event"]);
        promotion_affects_catalog.insert(
            label.to_owned(),
            json!(delta_affects_catalog_summary(&body)),
        );
    }

    for step in tape["daemon_steps"].as_array().expect("daemon_steps") {
        let mail = parse_worker_mail(&step["mail"]);
        client
            .send_command(
                &EnvironmentId::local(),
                RpcCommand::DeliverWorkerMail { mail },
            )
            .await
            .unwrap();
    }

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

    let gate_thread_id = tape["gate_check_thread_id"]
        .as_str()
        .expect("gate_check_thread_id");
    let wt_gate_ref = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from(gate_thread_id));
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

    let collapsed_remaining = refs_json(daemon_sections.visible_working_rows(&state));
    state.toggle_working_expanded();
    let expanded_remaining = refs_json(daemon_sections.visible_working_rows(&state));

    let mut req_gen = RequestGeneration::new();
    let gen_old = req_gen.advance();
    let gen_new = req_gen.advance();
    let stale_rejected = !req_gen.is_current(gen_old) && req_gen.is_current(gen_new);

    client.shutdown();
    daemon.shutdown().await;

    json!({
        "initial_working_count": initial_working_count,
        "initial_visible_working": initial_visible_working,
        "initial_needs_you_total": initial_needs_you_total,
        "quiet_affects_catalog": quiet_affects_catalog,
        "after_quiet_working_count": after_quiet_sections.working.len(),
        "after_quiet_needs_you_total": after_quiet_sections.needs_you_total,
        "promotion_affects_catalog": promotion_affects_catalog,
        "daemon_needs_you_order": refs_json(&daemon_sections.needs_you),
        "daemon_buckets": daemon_buckets,
        "wt_gate_pending_gates": wt_gate_pending_gates,
        "after_promotion_working_count": daemon_sections.working.len(),
        "after_promotion_visible_working_collapsed": collapsed_remaining,
        "after_promotion_visible_working_expanded": expanded_remaining,
        "after_promotion_needs_you_total": daemon_sections.needs_you_total,
        "stale_request_generation_rejected": stale_rejected,
    })
}

pub(super) fn replay_mention_serialization(tape: &Value) -> Value {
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
    let payload_from_first =
        ThreadReferencePayload::from_candidate(&all_candidates[0]).to_json_value();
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
