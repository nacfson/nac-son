mod tapes_catalog_socket;
mod tapes_inspector_theme;
mod tapes_timeline_mentions;

use nacson_oracle::DeterministicReplayEnv;
use nacson_proto::{
    DriverKind, EnvironmentId, Etag, GlobalThreadRef, ProjectId, SeqCursor, ShelfBucket, ThreadId,
    ThreadKindTag, ThreadSummary, TimelineEventBody, WorkerMail,
};
use serde_json::{Value, json};

use nacson_daemon::DaemonConfig;
use nacson_gpui::{
    SidebarSections, SidebarState, format_diff_stats, kind_badge, project_group_label,
    row_status_indicator, working_toggle_label,
};

pub async fn replay_gpui_controller_tape(tape: &Value) -> Value {
    let clock_ms = tape["clock_ms"].as_u64().unwrap_or(1_700_000_000_000) as i64;
    let initial_id = tape["initial_id"].as_u64().unwrap_or(1);
    let mut env = DeterministicReplayEnv::new(clock_ms, initial_id);

    match tape["kind"].as_str().expect("tape.kind must be string") {
        "catalog_partition" => tapes_catalog_socket::replay_catalog_partition(tape, &mut env).await,
        "socket_reconnect_replay" => {
            tapes_catalog_socket::replay_socket_reconnect(tape, &mut env).await
        }
        "offline_fail_fast" => tapes_timeline_mentions::replay_offline_fail_fast(tape, &mut env).await,
        "working_promotion" => {
            tapes_timeline_mentions::replay_working_promotion(tape, &mut env).await
        }
        "mention_serialization" => tapes_timeline_mentions::replay_mention_serialization(tape),
        "utf8_plex_diff_pty" => tapes_inspector_theme::replay_utf8_plex_diff_pty(tape),
        other => panic!("unsupported gpui tape kind: {other}"),
    }
}

pub(crate) fn daemon_cfg(dir: &tempfile::TempDir, env_id: &str) -> DaemonConfig {
    DaemonConfig {
        state_dir: dir.path().join(format!("state-{env_id}")),
        socket_path: dir.path().join(format!("{env_id}.sock")),
        loopback_port: 0,
        environment_id: EnvironmentId::from(env_id),
    }
}

pub(crate) fn parse_kind_tag(raw: &str) -> ThreadKindTag {
    match raw {
        "WorktreeAgent" => ThreadKindTag::WorktreeAgent,
        "BotSession" => ThreadKindTag::BotSession,
        "BotGroupRoom" => ThreadKindTag::BotGroupRoom,
        other => panic!("unknown ThreadKindTag: {other}"),
    }
}

pub(crate) fn parse_bucket(raw: &str) -> ShelfBucket {
    match raw {
        "Pinned" => ShelfBucket::Pinned,
        "ActiveNeedsAttention" => ShelfBucket::ActiveNeedsAttention,
        "Working" => ShelfBucket::Working,
        "Snoozed" => ShelfBucket::Snoozed,
        "Settled" => ShelfBucket::Settled,
        other => panic!("unknown ShelfBucket: {other}"),
    }
}

pub(crate) fn bucket_name(bucket: ShelfBucket) -> &'static str {
    match bucket {
        ShelfBucket::Pinned => "Pinned",
        ShelfBucket::ActiveNeedsAttention => "ActiveNeedsAttention",
        ShelfBucket::Working => "Working",
        ShelfBucket::Snoozed => "Snoozed",
        ShelfBucket::Settled => "Settled",
    }
}

pub(crate) fn driver_name(driver: &DriverKind) -> &'static str {
    match driver {
        DriverKind::ClaudeStreamJson { .. } => "ClaudeStreamJson",
        DriverKind::Acp { .. } => "Acp",
        DriverKind::CodexAppServer { .. } => "CodexAppServer",
    }
}

pub(crate) fn parse_driver(value: &Value) -> DriverKind {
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

pub(crate) fn parse_worker_mail(value: &Value) -> WorkerMail {
    let env_id = EnvironmentId::from(value["env"].as_str().expect("mail.env"));
    let child = GlobalThreadRef::new(env_id, ThreadId::from(value["thread_id"].as_str().expect("mail.thread_id")));
    match value["kind"].as_str().expect("mail.kind") {
        "worker_failed" => WorkerMail::WorkerFailed {
            child,
            reason: value["reason"].as_str().unwrap_or("failed").to_owned(),
        },
        "decision_gate" => WorkerMail::DecisionGateRequested {
            child,
            gate_id: value["gate_id"].as_str().expect("mail.gate_id").to_owned(),
            question: value["question"].as_str().expect("mail.question").to_owned(),
        },
        "worker_done" => WorkerMail::WorkerDone {
            child,
            diff_added: value["diff_added"].as_u64().unwrap_or(0) as u32,
            diff_removed: value["diff_removed"].as_u64().unwrap_or(0) as u32,
            summary: value["summary"].as_str().unwrap_or("done").to_owned(),
        },
        other => panic!("unknown WorkerMail kind: {other}"),
    }
}

pub(crate) fn parse_event_body(value: &Value) -> TimelineEventBody {
    match value["kind"].as_str().expect("event.kind") {
        "AssistantDelta" => TimelineEventBody::AssistantDelta {
            text: value["text"].as_str().unwrap_or("").to_owned(),
        },
        "TokenUsageRecorded" => TimelineEventBody::TokenUsageRecorded {
            tokens_used: value["tokens_used"].as_u64().unwrap_or(0),
        },
        "GateRequested" => TimelineEventBody::GateRequested {
            gate_id: value["gate_id"].as_str().expect("gate_id").to_owned(),
            question: value["question"].as_str().expect("question").to_owned(),
        },
        "WorkerMailReceived" => TimelineEventBody::WorkerMailReceived {
            mail: parse_worker_mail(&value["mail"]),
        },
        "BucketChanged" => TimelineEventBody::BucketChanged {
            bucket: parse_bucket(value["bucket"].as_str().expect("bucket")),
        },
        other => panic!("unknown event body kind: {other}"),
    }
}

pub(crate) fn parse_summary(item: &Value) -> ThreadSummary {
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

pub(crate) fn parse_summaries(value: &Value) -> Vec<ThreadSummary> {
    value
        .as_array()
        .expect("summaries must be array")
        .iter()
        .map(parse_summary)
        .collect()
}

pub(crate) fn refs_json(rows: &[ThreadSummary]) -> Vec<String> {
    rows.iter().map(|s| s.thread_ref.to_string()).collect()
}

pub(crate) fn section_snapshot_json(sections: &SidebarSections, state: &SidebarState) -> Value {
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
