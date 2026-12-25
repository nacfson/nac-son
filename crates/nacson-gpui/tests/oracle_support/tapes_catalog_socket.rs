use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use nacson_daemon::DaemonHandle;
use nacson_gpui::{
    LocalDaemonClient, PopoutWindowRegistry, SidebarSections, SidebarState, TimelineController,
    WindowSubscription,
};
use nacson_oracle::DeterministicReplayEnv;
use nacson_proto::{
    DriverKind, EnvironmentId, GlobalThreadRef, MAX_SUMMARY_WIRE_BYTES, RpcCommand, RpcResponse,
    SeqCursor, ThreadId, TimelineEvent, TimelineEventBody, TriggerSource,
};
use serde_json::{Value, json};
use tokio::time::timeout;

use super::{
    daemon_cfg, driver_name, parse_driver, parse_summaries, parse_worker_mail, section_snapshot_json,
};

async fn recv_delta_within(sub: &mut WindowSubscription, secs: u64) -> TimelineEvent {
    timeout(Duration::from_secs(secs), sub.recv())
        .await
        .expect("timed out waiting for delta event")
        .expect("delta stream closed unexpectedly")
}

pub(super) async fn replay_catalog_partition(
    tape: &Value,
    env: &mut DeterministicReplayEnv,
) -> Value {
    let summaries = parse_summaries(&tape["summaries"]);
    let all_within_wire_budget = summaries
        .iter()
        .all(|s| s.to_bounded_postcard().is_ok_and(|b| b.len() <= MAX_SUMMARY_WIRE_BYTES));

    let mut state = SidebarState::default();
    let unfiltered = SidebarSections::partition(&summaries, state.host_filter.as_ref());
    let unfiltered_json = section_snapshot_json(&unfiltered, &state);

    let filter_env = EnvironmentId::from(tape["host_filter"].as_str().expect("host_filter"));
    state.set_host_filter(Some(filter_env.clone()));
    let filtered_collapsed = SidebarSections::partition(&summaries, state.host_filter.as_ref());
    let filtered_collapsed_json = section_snapshot_json(&filtered_collapsed, &state);

    state.toggle_working_expanded();
    let filtered_expanded = SidebarSections::partition(&summaries, state.host_filter.as_ref());
    let filtered_expanded_json = section_snapshot_json(&filtered_expanded, &state);

    let dir = tempfile::tempdir().unwrap();
    let mut daemons: HashMap<String, DaemonHandle> = HashMap::new();
    for name in ["local", "buildBox", "zotDebian"] {
        daemons.insert(
            name.to_owned(),
            DaemonHandle::start(daemon_cfg(&dir, name)).await.unwrap(),
        );
    }

    for entry in tape["revalidation_threads"].as_array().expect("revalidation_threads") {
        let host = entry["env"].as_str().expect("thread.env");
        let tid = entry["thread_id"].as_str().expect("thread.thread_id");
        let title = entry["title"].as_str().expect("thread.title");
        let daemon = daemons.get(host).expect("known daemon host");
        daemon.create_test_thread(tid, title).await.unwrap();
        if let Some(run_id) = entry["run_id"].as_str() {
            daemon.set_test_active_run(tid, Some(run_id)).unwrap();
        }
    }

    let build_port = daemons["buildBox"].loopback_port();
    let build_token = daemons["buildBox"].issue_pair_token();
    let zot_port = daemons["zotDebian"].loopback_port();
    let zot_token = daemons["zotDebian"].issue_pair_token();

    let local_daemon = daemons.get("local").unwrap();
    local_daemon
        .attach_loopback_peer("buildBox", build_port, &build_token)
        .await
        .unwrap();
    local_daemon
        .attach_loopback_peer("zotDebian", zot_port, &zot_token)
        .await
        .unwrap();
    local_daemon.sync_once().await.unwrap();

    let client = LocalDaemonClient::connect(local_daemon.socket_path().to_path_buf())
        .await
        .unwrap();
    let cat1 = client.fetch_catalog().await.unwrap();
    let cat1_within_budget = cat1
        .iter()
        .all(|s| s.to_bounded_postcard().is_ok_and(|b| b.len() <= MAX_SUMMARY_WIRE_BYTES));
    let cat1_sections = SidebarSections::partition(&cat1, Some(&filter_env));

    local_daemon.sync_once().await.unwrap();
    let cat2 = client.fetch_catalog().await.unwrap();
    let unchanged_not_modified = Arc::ptr_eq(&cat1, &cat2);

    let mutation = &tape["revalidation_mutation"];
    let mut_env = mutation["env"].as_str().expect("mutation.env");
    let mut_mail = parse_worker_mail(&mutation["mail"]);
    let mut_client = LocalDaemonClient::connect(daemons[mut_env].socket_path().to_path_buf())
        .await
        .unwrap();
    mut_client
        .send_command(
            &EnvironmentId::from(mut_env),
            RpcCommand::DeliverWorkerMail { mail: mut_mail },
        )
        .await
        .unwrap();
    mut_client.shutdown();

    local_daemon.sync_once().await.unwrap();
    let cat3 = client.fetch_catalog().await.unwrap();
    let etag_advanced = !Arc::ptr_eq(&cat2, &cat3);
    let cat3_within_budget = cat3
        .iter()
        .all(|s| s.to_bounded_postcard().is_ok_and(|b| b.len() <= MAX_SUMMARY_WIRE_BYTES));
    let cat3_sections = SidebarSections::partition(&cat3, Some(&filter_env));

    client.shutdown();
    for (_, daemon) in daemons {
        daemon.shutdown().await;
    }

    let replay_token = env.next_deterministic_id("paint");
    json!({
        "replay_id": replay_token,
        "all_within_wire_budget": all_within_wire_budget,
        "unfiltered_collapsed": unfiltered_json,
        "filtered_collapsed": filtered_collapsed_json,
        "filtered_expanded": filtered_expanded_json,
        "revalidation": {
            "initial_environments": cat1_sections
                .environments
                .iter()
                .map(EnvironmentId::as_str)
                .collect::<Vec<_>>(),
            "initial_within_budget": cat1_within_budget,
            "initial_needs_you_total": cat1_sections.needs_you_total,
            "unchanged_not_modified": unchanged_not_modified,
            "etag_advanced_after_mutation": etag_advanced,
            "after_within_budget": cat3_within_budget,
            "after_environments": cat3_sections
                .environments
                .iter()
                .map(EnvironmentId::as_str)
                .collect::<Vec<_>>(),
            "after_needs_you_total": cat3_sections.needs_you_total,
        },
    })
}

pub(super) async fn replay_socket_reconnect(
    tape: &Value,
    env: &mut DeterministicReplayEnv,
) -> Value {
    let dir = tempfile::tempdir().unwrap();
    let thread_id_str = tape["thread_id"].as_str().expect("thread_id");
    let branch = tape["branch"].as_str().expect("branch");
    let prompt_before = tape["prompt_before_drop"]
        .as_str()
        .expect("prompt_before_drop");
    let prompt_after = tape["prompt_after_restart"]
        .as_str()
        .expect("prompt_after_restart");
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
                driver: switch_driver,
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
    let unique_reconnect_seqs = seen_seqs.insert(ev_p2.seq) && seen_seqs.insert(ev_p3.seq);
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
