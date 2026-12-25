use std::path::PathBuf;

use nacson_proto::{
    DriverKind, EnvironmentId, GlobalThreadRef, ProjectId, RpcCommand, RpcResponse, SeqCursor,
    ShelfBucket, ThreadId, ThreadKind, TimelineEvent, TimelineEventBody,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixListener;

use crate::client::LocalDaemonClient;

use super::*;

#[tokio::test]
async fn bucket_changed_updates_settled_and_open_pr_persists_across_events() {
    let client = LocalDaemonClient::mock_connected().await;
    let thread_ref = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-bucket"));
    client
        .send_command(
            &EnvironmentId::local(),
            RpcCommand::CreateThread {
                thread_id: thread_ref.thread_id.clone(),
                title: "feat/bucket".to_owned(),
                kind: ThreadKind::WorktreeAgent {
                    project_id: ProjectId::from("nac-son"),
                    branch: "feat/bucket".to_owned(),
                    worktree_path: PathBuf::from("/tmp/wt-bucket"),
                    driver: DriverKind::ClaudeStreamJson {
                        binary: "claude".to_owned(),
                    },
                },
                provenance: None,
                pinned: false,
            },
        )
        .await
        .unwrap();

    let mut ctrl = TimelineController::new(
        client,
        thread_ref.clone(),
        DriverKind::ClaudeStreamJson {
            binary: "claude".to_owned(),
        },
    );
    ctrl.apply_event(TimelineEvent {
        seq: SeqCursor(1),
        thread_ref: thread_ref.clone(),
        timestamp_ms: 1,
        body: TimelineEventBody::BucketChanged {
            bucket: ShelfBucket::Settled,
        },
    });
    assert!(ctrl.is_settled());
    ctrl.apply_event(TimelineEvent {
        seq: SeqCursor(2),
        thread_ref: thread_ref.clone(),
        timestamp_ms: 2,
        body: TimelineEventBody::BucketChanged {
            bucket: ShelfBucket::Working,
        },
    });
    assert!(!ctrl.is_settled());

    ctrl.submit_action(UserThreadAction::OpenPr {
        title: "Keep PR URL".to_owned(),
    })
    .await
    .unwrap();
    let opened_url = ctrl.active_pr_url().map(str::to_owned).unwrap();
    ctrl.apply_event(TimelineEvent {
        seq: SeqCursor(3),
        thread_ref,
        timestamp_ms: 3,
        body: TimelineEventBody::PinnedChanged { pinned: true },
    });
    assert_eq!(ctrl.active_pr_url(), Some(opened_url.as_str()));
}

#[tokio::test]
async fn vcs_handlers_reject_unexpected_rpc_response_variants() {
    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("wrong-resp.sock");
    let listener = UnixListener::bind(&sock_path).unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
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
                    _ => RpcResponse::Ack { seq: SeqCursor(1) },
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
    let client = LocalDaemonClient::connect(sock_path).await.unwrap();
    let mut ctrl = TimelineController::new(
        client,
        GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("wt-bad")),
        DriverKind::ClaudeStreamJson {
            binary: "claude".to_owned(),
        },
    );
    for action in [
        UserThreadAction::Commit {
            message: "msg".into(),
        },
        UserThreadAction::Push,
        UserThreadAction::OpenPr {
            title: "title".into(),
        },
    ] {
        let err = ctrl
            .submit_action(action)
            .await
            .expect_err("unexpected Ack must error");
        assert!(err.message.contains("Unexpected response"));
    }
}
