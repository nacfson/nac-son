use std::collections::HashSet;

use nacson_daemon::{DaemonConfig, DaemonHandle};
use nacson_proto::{
    DriverKind, ProjectId, ShelfBucket, ThreadId, ThreadKind, ThreadKindTag, TimelineEventBody,
    TriggerSource,
};
use tokio::net::UnixListener;
use tokio::time::timeout;

use super::*;

fn daemon_cfg(dir: &tempfile::TempDir, env_id: &str) -> DaemonConfig {
    DaemonConfig {
        state_dir: dir.path().join("state"),
        socket_path: dir.path().join("nacsond.sock"),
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

async fn verify_unix_socket_etag_hit_and_reconnect_without_duplicate_seq() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = daemon_cfg(&dir, "local");
    let socket_path = cfg.socket_path.clone();
    let daemon1 = DaemonHandle::start(cfg.clone()).await.unwrap();
    daemon1
        .create_test_thread("th-1", "feat/client")
        .await
        .unwrap();

    let client = LocalDaemonClient::connect(socket_path.clone())
        .await
        .unwrap();
    let mut primary = client.subscribe_window();
    let mut secondary = client.subscribe_window();
    assert_eq!(client.active_subscriber_count(), 2);
    assert!(primary.is_connected());

    let cat1 = client.fetch_catalog().await.unwrap();
    let cat2 = client.fetch_catalog().await.unwrap();
    assert!(
        Arc::ptr_eq(&cat1, &cat2),
        "second fetch_catalog must reuse cached Arc on NotModified"
    );
    assert_eq!(cat1.len(), 1);

    let thread_ref = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("th-1"));
    let page1 = client.fetch_thread_page(&thread_ref).await.unwrap();
    let page2 = client.fetch_thread_page(&thread_ref).await.unwrap();
    assert!(
        Arc::ptr_eq(&page1, &page2),
        "second fetch_thread_page must reuse cached Arc on NotModified"
    );
    assert_eq!(page1.events.len(), 1);

    let prompt1_seq = match client
        .send_command(
            &EnvironmentId::local(),
            RpcCommand::AppendPrompt {
                thread_ref: thread_ref.clone(),
                text: "before-restart".into(),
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
    let ev_s1 = recv_delta_within(&mut secondary, 3).await;
    assert_eq!(ev_p1.seq, prompt1_seq);
    assert_eq!(ev_s1.seq, prompt1_seq);

    let page3 = client.fetch_thread_page(&thread_ref).await.unwrap();
    assert!(!Arc::ptr_eq(&page1, &page3));
    assert_eq!(page3.events.len(), 2);
    let page4 = client.fetch_thread_page(&thread_ref).await.unwrap();
    assert!(Arc::ptr_eq(&page3, &page4));

    drop(secondary);
    assert_eq!(client.active_subscriber_count(), 1);

    daemon1.shutdown().await;
    tokio::time::sleep(Duration::from_millis(60)).await;

    let daemon2 = DaemonHandle::start(cfg).await.unwrap();
    let prompt2_seq = match client
        .send_command(
            &EnvironmentId::local(),
            RpcCommand::AppendPrompt {
                thread_ref: thread_ref.clone(),
                text: "after-restart".into(),
                trigger_source: TriggerSource::Operator,
            },
        )
        .await
        .unwrap()
    {
        RpcResponse::Ack { seq } => seq,
        other => panic!("expected Ack, got {other:?}"),
    };
    let prompt3_seq = match client
        .send_command(
            &EnvironmentId::local(),
            RpcCommand::SwitchThreadDriver {
                thread_ref: thread_ref.clone(),
                driver: DriverKind::CodexAppServer {
                    binary: "codex".into(),
                },
            },
        )
        .await
        .unwrap()
    {
        RpcResponse::Ack { seq } => seq,
        other => panic!("expected Ack, got {other:?}"),
    };

    let mut seen = HashSet::new();
    seen.insert(ev_p1.seq);
    let ev_p2 = recv_delta_within(&mut primary, 5).await;
    let ev_p3 = recv_delta_within(&mut primary, 5).await;
    assert!(primary.is_connected());
    assert!(seen.insert(ev_p2.seq), "duplicate seq {}", ev_p2.seq);
    assert!(seen.insert(ev_p3.seq), "duplicate seq {}", ev_p3.seq);
    assert_eq!(ev_p2.seq, prompt2_seq);
    assert_eq!(ev_p3.seq, prompt3_seq);
    assert!(matches!(
        ev_p3.body,
        TimelineEventBody::DriverSwitched {
            driver: DriverKind::CodexAppServer { .. }
        }
    ));

    let no_dup = timeout(Duration::from_millis(200), primary.recv()).await;
    assert!(
        no_dup.is_err(),
        "unexpected duplicate or extra event: {no_dup:?}"
    );

    client.shutdown();
    daemon2.shutdown().await;
}

#[tokio::test]
async fn client_serves_cached_page_on_etag_not_modified_and_resumes_after_socket_restart() {
    verify_unix_socket_etag_hit_and_reconnect_without_duplicate_seq().await;
}

#[tokio::test]
async fn client_rejects_oversized_frame_before_allocating() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("bad.sock");
    let listener = UnixListener::bind(&sock).unwrap();
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let mut len_buf = [0u8; 4];
            if stream.read_exact(&mut len_buf).await.is_err() {
                continue;
            }
            let req_len = u32::from_be_bytes(len_buf) as usize;
            let mut req = vec![0u8; req_len];
            let _ = stream.read_exact(&mut req).await;
            let bad_len = (MAX_CLIENT_FRAME_BYTES as u32) + 1;
            let _ = stream.write_all(&bad_len.to_be_bytes()).await;
            let _ = stream.flush().await;
        }
    });

    let err = match LocalDaemonClient::connect(sock).await {
        Ok(_) => panic!("oversized frame must fail connect"),
        Err(err) => err,
    };
    assert!(
        matches!(err, ClientError::Protocol(_)),
        "expected Protocol error for oversized frame, got {err:?}"
    );
    server.abort();
}

#[tokio::test]
async fn client_mock_connected_supports_catalog_etag_and_thread_commands() {
    let client = LocalDaemonClient::mock_connected().await;
    let cat1 = client.fetch_catalog().await.unwrap();
    let cat2 = client.fetch_catalog().await.unwrap();
    assert!(Arc::ptr_eq(&cat1, &cat2));
    assert!(cat1.is_empty());

    let tid = ThreadId::from("mock-th-1");
    let thread_ref = GlobalThreadRef::new(EnvironmentId::local(), tid.clone());
    let mut sub = client.subscribe_window();
    client
        .send_command(
            &EnvironmentId::local(),
            RpcCommand::CreateThread {
                thread_id: tid,
                title: "mock".into(),
                kind: ThreadKind::WorktreeAgent {
                    project_id: ProjectId::from("nac-son"),
                    branch: "main".into(),
                    worktree_path: PathBuf::from("/tmp/mock-wt"),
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
    let ev = recv_delta_within(&mut sub, 2).await;
    assert_eq!(ev.thread_ref, thread_ref);

    let cat3 = client.fetch_catalog().await.unwrap();
    assert_eq!(cat3.len(), 1);
    let page1 = client.fetch_thread_page(&thread_ref).await.unwrap();
    let page2 = client.fetch_thread_page(&thread_ref).await.unwrap();
    assert!(Arc::ptr_eq(&page1, &page2));
}

#[tokio::test]
async fn client_returns_offline_error_for_remote_driver_switch_and_rejects_group_room_driver_switch()
{
    let dir = tempfile::tempdir().unwrap();
    let cfg = daemon_cfg(&dir, "local");
    let socket_path = cfg.socket_path.clone();
    let daemon = DaemonHandle::start(cfg).await.unwrap();
    daemon.create_test_thread("th-cap", "feat/cap").await.unwrap();

    let remote_ref = GlobalThreadRef::new(
        EnvironmentId::from("zotDebian"),
        ThreadId::from("remote-th"),
    );
    let client = LocalDaemonClient::connect(socket_path).await.unwrap();
    let err = client
        .send_command(
            &EnvironmentId::from("zotDebian"),
            RpcCommand::SwitchThreadDriver {
                thread_ref: remote_ref,
                driver: DriverKind::ClaudeStreamJson {
                    binary: "claude".into(),
                },
            },
        )
        .await
        .unwrap_err();
    assert_eq!(
        err,
        RpcError::EnvironmentOffline {
            environment_id: EnvironmentId::from("zotDebian"),
        }
    );

    let bot_ref = GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("group-1"));
    client
        .send_command(
            &EnvironmentId::local(),
            RpcCommand::CreateThread {
                thread_id: ThreadId::from("group-1"),
                title: "room".into(),
                kind: ThreadKind::BotGroupRoom {
                    participants: vec!["a".into()],
                    lead_bot: "a".into(),
                    max_bot_turns: 2,
                },
                provenance: None,
                pinned: false,
            },
        )
        .await
        .unwrap();
    let group_err = client
        .send_command(
            &EnvironmentId::local(),
            RpcCommand::SwitchThreadDriver {
                thread_ref: bot_ref,
                driver: DriverKind::ClaudeStreamJson {
                    binary: "claude".into(),
                },
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(group_err, RpcError::InvalidRequest(_)));

    client.shutdown();
    daemon.shutdown().await;
}

#[tokio::test]
async fn client_handles_replay_truncation_by_clearing_cache_and_emitting_resync() {
    use std::sync::atomic::AtomicUsize;

    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("trunc.sock");
    let listener = UnixListener::bind(&sock).unwrap();
    let drop_first_stream = Arc::new(tokio::sync::Notify::new());
    let drop_trigger = Arc::clone(&drop_first_stream);
    let sub_calls = Arc::new(AtomicUsize::new(0));
    let server = tokio::spawn(async move {
        let cat_etag = Etag::from_hash_hex(&"b".repeat(64));
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let drop_first_stream = Arc::clone(&drop_first_stream);
            let sub_calls = Arc::clone(&sub_calls);
            let cat_etag = cat_etag.clone();
            tokio::spawn(async move {
                let mut len_buf = [0u8; 4];
                if stream.read_exact(&mut len_buf).await.is_err() {
                    return;
                }
                let req_len = u32::from_be_bytes(len_buf) as usize;
                let mut req = vec![0u8; req_len];
                if stream.read_exact(&mut req).await.is_err() {
                    return;
                }
                let cmd: RpcCommand = postcard::from_bytes(&req).unwrap();
                match cmd {
                    RpcCommand::SubscribeDeltas { since } => {
                        let call_num = sub_calls.fetch_add(1, Ordering::AcqRel) + 1;
                        let resp = if call_num == 1 {
                            RpcResponse::Deltas { events: Vec::new() }
                        } else if since.0 < 1500 {
                            RpcResponse::Error(RpcError::DeltaReplayTruncated {
                                latest_seq: SeqCursor(1500),
                            })
                        } else {
                            RpcResponse::Deltas {
                                events: vec![TimelineEvent {
                                    seq: SeqCursor(1501),
                                    thread_ref: GlobalThreadRef::new(
                                        EnvironmentId::local(),
                                        ThreadId::from("t"),
                                    ),
                                    timestamp_ms: 1501,
                                    body: TimelineEventBody::Settled,
                                }],
                            }
                        };
                        let bytes = postcard::to_allocvec(&resp).unwrap();
                        let _ = stream.write_all(&(bytes.len() as u32).to_be_bytes()).await;
                        let _ = stream.write_all(&bytes).await;
                        let _ = stream.flush().await;
                        if call_num == 1 {
                            drop_first_stream.notified().await;
                        } else if since.0 >= 1500 {
                            tokio::time::sleep(Duration::from_secs(2)).await;
                        }
                    }
                    RpcCommand::GetCatalogConditional { if_none_match } => {
                        let resp = if if_none_match.as_ref() == Some(&cat_etag) {
                            RpcResponse::NotModified {
                                etag: cat_etag.clone(),
                            }
                        } else {
                            let summary = ThreadSummary::new_bounded(
                                GlobalThreadRef::new(
                                    EnvironmentId::local(),
                                    ThreadId::from("t"),
                                ),
                                "t".into(),
                                ThreadKindTag::WorktreeAgent,
                                None,
                                ShelfBucket::Working,
                                false,
                                false,
                                None,
                                None,
                                Etag::from_hash_hex(&"a".repeat(64)),
                                SeqCursor(1500),
                            );
                            RpcResponse::Catalog {
                                summaries: vec![summary],
                                etag: cat_etag.clone(),
                            }
                        };
                        let bytes = postcard::to_allocvec(&resp).unwrap();
                        let _ = stream.write_all(&(bytes.len() as u32).to_be_bytes()).await;
                        let _ = stream.write_all(&bytes).await;
                        let _ = stream.flush().await;
                    }
                    _ => {
                        let resp =
                            RpcResponse::Error(RpcError::InvalidRequest("unexpected".into()));
                        let bytes = postcard::to_allocvec(&resp).unwrap();
                        let _ = stream.write_all(&(bytes.len() as u32).to_be_bytes()).await;
                        let _ = stream.write_all(&bytes).await;
                        let _ = stream.flush().await;
                    }
                }
            });
        }
    });

    let client = timeout(Duration::from_secs(5), LocalDaemonClient::connect(sock))
        .await
        .expect("connect timed out")
        .unwrap();
    let before = timeout(Duration::from_secs(5), client.fetch_catalog())
        .await
        .expect("initial fetch_catalog timed out")
        .unwrap();
    let mut sub = client.subscribe_window();
    drop_trigger.notify_one();
    let event = timeout(Duration::from_secs(5), sub.recv_event())
        .await
        .expect("expected ResyncRequired after replay truncation")
        .expect("subscription unexpectedly closed");
    assert_eq!(event, ClientStreamEvent::ResyncRequired);
    let resumed = recv_delta_within(&mut sub, 5).await;
    assert_eq!(resumed.seq, SeqCursor(1501));
    let after = timeout(Duration::from_secs(5), client.fetch_catalog())
        .await
        .expect("post-resync fetch_catalog timed out")
        .unwrap();
    assert!(
        !Arc::ptr_eq(&before, &after),
        "replay truncation must invalidate cached catalog"
    );
    let after_hit = timeout(Duration::from_secs(5), client.fetch_catalog())
        .await
        .expect("post-resync cache-hit fetch_catalog timed out")
        .unwrap();
    assert!(
        Arc::ptr_eq(&after, &after_hit),
        "post-resync catalog fetch must reuse refreshed Arc on NotModified"
    );
    client.shutdown();
    server.abort();
}

async fn write_test_response(stream: &mut UnixStream, resp: &RpcResponse) {
    let bytes = postcard::to_allocvec(resp).unwrap();
    let _ = stream.write_all(&(bytes.len() as u32).to_be_bytes()).await;
    let _ = stream.write_all(&bytes).await;
    let _ = stream.flush().await;
}

async fn read_test_command(stream: &mut UnixStream) -> Option<RpcCommand> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await.ok()?;
    let req_len = u32::from_be_bytes(len_buf) as usize;
    let mut req = vec![0u8; req_len];
    stream.read_exact(&mut req).await.ok()?;
    postcard::from_bytes(&req).ok()
}

fn test_summary(env_id: &str, thread_id: &str, last_seq: u64, etag_hex: char) -> ThreadSummary {
    ThreadSummary::new_bounded(
        GlobalThreadRef::new(EnvironmentId::from(env_id), ThreadId::from(thread_id)),
        thread_id.into(),
        ThreadKindTag::WorktreeAgent,
        None,
        ShelfBucket::Working,
        false,
        false,
        None,
        None,
        Etag::from_hash_hex(&etag_hex.to_string().repeat(64)),
        SeqCursor(last_seq),
    )
}

#[tokio::test]
async fn client_resync_uses_local_truncated_seq_ignoring_higher_remote_catalog_seq() {
    use std::sync::atomic::AtomicUsize;

    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("trunc-remote.sock");
    let listener = UnixListener::bind(&sock).unwrap();
    let drop_first_stream = Arc::new(tokio::sync::Notify::new());
    let drop_trigger = Arc::clone(&drop_first_stream);
    let sub_calls = Arc::new(AtomicUsize::new(0));
    let observed_resumed_since = Arc::new(Mutex::new(None));
    let observed_since_ref = Arc::clone(&observed_resumed_since);

    let server = tokio::spawn(async move {
        let cat_etag = Etag::from_hash_hex(&"c".repeat(64));
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let drop_first_stream = Arc::clone(&drop_first_stream);
            let sub_calls = Arc::clone(&sub_calls);
            let observed_resumed_since = Arc::clone(&observed_resumed_since);
            let cat_etag = cat_etag.clone();
            tokio::spawn(async move {
                let Some(cmd) = read_test_command(&mut stream).await else {
                    return;
                };
                match cmd {
                    RpcCommand::SubscribeDeltas { since } => {
                        let call_num = sub_calls.fetch_add(1, Ordering::AcqRel) + 1;
                        if call_num == 1 {
                            write_test_response(
                                &mut stream,
                                &RpcResponse::Deltas { events: Vec::new() },
                            )
                            .await;
                            drop_first_stream.notified().await;
                        } else if since.0 < 1_050 {
                            write_test_response(
                                &mut stream,
                                &RpcResponse::Error(RpcError::DeltaReplayTruncated {
                                    latest_seq: SeqCursor(1_050),
                                }),
                            )
                            .await;
                        } else {
                            *observed_resumed_since
                                .lock()
                                .unwrap_or_else(|e| e.into_inner()) = Some(since);
                            write_test_response(
                                &mut stream,
                                &RpcResponse::Deltas {
                                    events: vec![TimelineEvent {
                                        seq: SeqCursor(1_051),
                                        thread_ref: GlobalThreadRef::new(
                                            EnvironmentId::local(),
                                            ThreadId::from("local-th"),
                                        ),
                                        timestamp_ms: 1_051,
                                        body: TimelineEventBody::Settled,
                                    }],
                                },
                            )
                            .await;
                            tokio::time::sleep(Duration::from_secs(2)).await;
                        }
                    }
                    RpcCommand::GetCatalogConditional { if_none_match } => {
                        let resp = if if_none_match.as_ref() == Some(&cat_etag) {
                            RpcResponse::NotModified { etag: cat_etag }
                        } else {
                            RpcResponse::Catalog {
                                summaries: vec![
                                    test_summary("local", "local-th", 1_050, '1'),
                                    test_summary("zotDebian", "remote-th", 50_000, '2'),
                                ],
                                etag: cat_etag,
                            }
                        };
                        write_test_response(&mut stream, &resp).await;
                    }
                    _ => {
                        write_test_response(
                            &mut stream,
                            &RpcResponse::Error(RpcError::InvalidRequest("unexpected".into())),
                        )
                        .await;
                    }
                }
            });
        }
    });

    let client = timeout(Duration::from_secs(5), LocalDaemonClient::connect(sock))
        .await
        .expect("connect timed out")
        .unwrap();
    let mut sub = client.subscribe_window();
    drop_trigger.notify_one();

    let ev = timeout(Duration::from_secs(2), sub.recv_event())
        .await
        .expect("expected ResyncRequired after DeltaReplayTruncated")
        .expect("subscription unexpectedly closed");
    assert_eq!(ev, ClientStreamEvent::ResyncRequired);

    let resumed = recv_delta_within(&mut sub, 2).await;
    assert_eq!(resumed.seq, SeqCursor(1_051));
    assert_eq!(
        *observed_since_ref.lock().unwrap_or_else(|e| e.into_inner()),
        Some(SeqCursor(1_050)),
        "resync must resume from local DeltaReplayTruncated latest_seq, not remote peer seq"
    );
    assert_eq!(client.shared.last_seen_seq(), SeqCursor(1_051));

    client.shutdown();
    server.abort();
}

#[tokio::test]
async fn client_resync_orders_catalog_refresh_before_resync_event_and_preserves_concurrent_cache()
{
    use std::sync::atomic::AtomicUsize;

    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("trunc-order.sock");
    let listener = UnixListener::bind(&sock).unwrap();
    let drop_first_stream = Arc::new(tokio::sync::Notify::new());
    let drop_trigger = Arc::clone(&drop_first_stream);
    let resync_cat_entered = Arc::new(tokio::sync::Notify::new());
    let resync_cat_entered_rx = Arc::clone(&resync_cat_entered);
    let release_resync_cat = Arc::new(tokio::sync::Notify::new());
    let release_resync_cat_tx = Arc::clone(&release_resync_cat);
    let sub_calls = Arc::new(AtomicUsize::new(0));
    let cat_calls = Arc::new(AtomicUsize::new(0));

    let server = tokio::spawn(async move {
        let initial_etag = Etag::from_hash_hex(&"0".repeat(64));
        let stale_resync_etag = Etag::from_hash_hex(&"1".repeat(64));
        let newer_etag = Etag::from_hash_hex(&"2".repeat(64));
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let drop_first_stream = Arc::clone(&drop_first_stream);
            let resync_cat_entered = Arc::clone(&resync_cat_entered);
            let release_resync_cat = Arc::clone(&release_resync_cat);
            let sub_calls = Arc::clone(&sub_calls);
            let cat_calls = Arc::clone(&cat_calls);
            let initial_etag = initial_etag.clone();
            let stale_resync_etag = stale_resync_etag.clone();
            let newer_etag = newer_etag.clone();
            tokio::spawn(async move {
                let Some(cmd) = read_test_command(&mut stream).await else {
                    return;
                };
                match cmd {
                    RpcCommand::SubscribeDeltas { since } => {
                        let call_num = sub_calls.fetch_add(1, Ordering::AcqRel) + 1;
                        if call_num == 1 {
                            write_test_response(
                                &mut stream,
                                &RpcResponse::Deltas { events: Vec::new() },
                            )
                            .await;
                            drop_first_stream.notified().await;
                        } else if since.0 < 1_050 {
                            write_test_response(
                                &mut stream,
                                &RpcResponse::Error(RpcError::DeltaReplayTruncated {
                                    latest_seq: SeqCursor(1_050),
                                }),
                            )
                            .await;
                        } else {
                            write_test_response(
                                &mut stream,
                                &RpcResponse::Deltas {
                                    events: vec![TimelineEvent {
                                        seq: SeqCursor(1_051),
                                        thread_ref: GlobalThreadRef::new(
                                            EnvironmentId::local(),
                                            ThreadId::from("local-th"),
                                        ),
                                        timestamp_ms: 1_051,
                                        body: TimelineEventBody::Settled,
                                    }],
                                },
                            )
                            .await;
                            tokio::time::sleep(Duration::from_secs(2)).await;
                        }
                    }
                    RpcCommand::GetCatalogConditional { if_none_match } => {
                        let call_num = cat_calls.fetch_add(1, Ordering::AcqRel) + 1;
                        let resp = match call_num {
                            1 => RpcResponse::Catalog {
                                summaries: vec![test_summary("local", "old-th", 1, '0')],
                                etag: initial_etag,
                            },
                            2 => RpcResponse::Error(RpcError::Internal("transient".into())),
                            3 => {
                                resync_cat_entered.notify_one();
                                let _ = timeout(
                                    Duration::from_secs(5),
                                    release_resync_cat.notified(),
                                )
                                .await;
                                RpcResponse::Catalog {
                                    summaries: vec![test_summary("local", "stale-th", 1_050, '1')],
                                    etag: stale_resync_etag,
                                }
                            }
                            _ => {
                                if if_none_match.as_ref() == Some(&newer_etag) {
                                    RpcResponse::NotModified { etag: newer_etag }
                                } else {
                                    RpcResponse::Catalog {
                                        summaries: vec![test_summary(
                                            "local", "newer-th", 1_051, '2',
                                        )],
                                        etag: newer_etag,
                                    }
                                }
                            }
                        };
                        write_test_response(&mut stream, &resp).await;
                    }
                    _ => {
                        write_test_response(
                            &mut stream,
                            &RpcResponse::Error(RpcError::InvalidRequest("unexpected".into())),
                        )
                        .await;
                    }
                }
            });
        }
    });

    let client = timeout(Duration::from_secs(5), LocalDaemonClient::connect(sock))
        .await
        .expect("connect timed out")
        .unwrap();
    let _initial = timeout(Duration::from_secs(5), client.fetch_catalog())
        .await
        .expect("initial fetch timed out")
        .unwrap();
    let mut sub = client.subscribe_window();
    drop_trigger.notify_one();

    timeout(Duration::from_secs(5), resync_cat_entered_rx.notified())
        .await
        .expect("resync did not retry catalog fetch after transient error");
    assert!(
        timeout(Duration::from_millis(120), sub.recv_event())
            .await
            .is_err(),
        "ResyncRequired must not be emitted before catalog refresh succeeds"
    );
    let newer = timeout(Duration::from_secs(5), client.fetch_catalog())
        .await
        .expect("concurrent fetch_catalog timed out")
        .unwrap();
    assert_eq!(newer[0].thread_ref.thread_id.as_str(), "newer-th");

    release_resync_cat_tx.notify_one();
    let ev = timeout(Duration::from_secs(5), sub.recv_event())
        .await
        .expect("expected ResyncRequired after catalog refresh completed")
        .expect("subscription unexpectedly closed");
    assert_eq!(ev, ClientStreamEvent::ResyncRequired);
    let resumed = recv_delta_within(&mut sub, 5).await;
    assert_eq!(resumed.seq, SeqCursor(1_051));

    let after = timeout(Duration::from_secs(5), client.fetch_catalog())
        .await
        .expect("post-resync fetch_catalog timed out")
        .unwrap();
    assert!(
        Arc::ptr_eq(&newer, &after),
        "slower resync catalog write must not clobber newer concurrent catalog entry"
    );
    assert!(
        timeout(Duration::from_millis(120), sub.recv_event())
            .await
            .is_err(),
        "ResyncRequired must only be emitted once per truncation recovery"
    );

    client.shutdown();
    server.abort();
}

#[tokio::test]
async fn send_command_rejects_empty_and_mismatched_environment_id_before_socket_io() {
    use std::sync::atomic::AtomicUsize;

    use nacson_proto::WorkerMail;

    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("env-check.sock");
    let listener = UnixListener::bind(&sock).unwrap();
    let non_stream_requests = Arc::new(AtomicUsize::new(0));
    let non_stream_requests_ref = Arc::clone(&non_stream_requests);
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let non_stream_requests = Arc::clone(&non_stream_requests);
            tokio::spawn(async move {
                let Some(cmd) = read_test_command(&mut stream).await else {
                    return;
                };
                if matches!(cmd, RpcCommand::SubscribeDeltas { .. }) {
                    write_test_response(
                        &mut stream,
                        &RpcResponse::Deltas { events: Vec::new() },
                    )
                    .await;
                    tokio::time::sleep(Duration::from_secs(2)).await;
                } else {
                    non_stream_requests.fetch_add(1, Ordering::AcqRel);
                    write_test_response(
                        &mut stream,
                        &RpcResponse::Ack { seq: SeqCursor(1) },
                    )
                    .await;
                }
            });
        }
    });

    let client = timeout(Duration::from_secs(5), LocalDaemonClient::connect(sock))
        .await
        .expect("connect timed out")
        .unwrap();
    let local = EnvironmentId::local();
    let remote = EnvironmentId::from("zotDebian");
    let local_ref = GlobalThreadRef::new(local.clone(), ThreadId::from("th-1"));
    let remote_ref = GlobalThreadRef::new(remote.clone(), ThreadId::from("th-2"));

    for empty in ["", "   "] {
        let err = client
            .send_command(&EnvironmentId::from(empty), RpcCommand::GetCatalog)
            .await
            .unwrap_err();
        assert!(
            matches!(err, RpcError::InvalidRequest(_)),
            "expected InvalidRequest for empty env {empty:?}, got {err:?}"
        );
    }

    let mismatched_cmds = vec![
        RpcCommand::GetHistoryPage {
            thread_ref: local_ref.clone(),
            before_seq: None,
        },
        RpcCommand::GetHistoryPageConditional {
            thread_ref: local_ref.clone(),
            before_seq: None,
            if_none_match: None,
        },
        RpcCommand::AppendPrompt {
            thread_ref: local_ref.clone(),
            text: "hi".into(),
            trigger_source: TriggerSource::Operator,
        },
        RpcCommand::ResolveGate {
            thread_ref: local_ref.clone(),
            gate_id: "g-1".into(),
            approved: true,
            answer: None,
        },
        RpcCommand::SetPinned {
            thread_ref: local_ref.clone(),
            pinned: true,
        },
        RpcCommand::SnoozeThread {
            thread_ref: local_ref.clone(),
            snoozed: true,
        },
        RpcCommand::SettleThread {
            thread_ref: local_ref.clone(),
        },
        RpcCommand::GetDiffSnapshot {
            thread_ref: local_ref.clone(),
        },
        RpcCommand::ExpandFilePatch {
            thread_ref: local_ref.clone(),
            rel_path: "a.rs".into(),
        },
        RpcCommand::SwitchThreadDriver {
            thread_ref: local_ref,
            driver: DriverKind::ClaudeStreamJson {
                binary: "claude".into(),
            },
        },
        RpcCommand::CreateThread {
            thread_id: ThreadId::from("new-1"),
            title: "t".into(),
            kind: ThreadKind::BotGroupRoom {
                participants: vec!["a".into()],
                lead_bot: "a".into(),
                max_bot_turns: 1,
            },
            provenance: None,
            pinned: false,
        },
    ];

    for cmd in mismatched_cmds {
        let err = client.send_command(&remote, cmd).await.unwrap_err();
        assert!(
            matches!(err, RpcError::InvalidRequest(_)),
            "expected InvalidRequest for mismatched env, got {err:?}"
        );
    }

    let mismatched_mail = vec![
        WorkerMail::WorkerDone {
            child: remote_ref.clone(),
            diff_added: 1,
            diff_removed: 0,
            summary: "done".into(),
        },
        WorkerMail::WorkerFailed {
            child: remote_ref.clone(),
            reason: "boom".into(),
        },
        WorkerMail::DecisionGateRequested {
            child: remote_ref,
            gate_id: "g-2".into(),
            question: "proceed?".into(),
        },
    ];
    for mail in mismatched_mail {
        let err = client
            .send_command(&local, RpcCommand::DeliverWorkerMail { mail })
            .await
            .unwrap_err();
        assert!(
            matches!(err, RpcError::InvalidRequest(_)),
            "expected InvalidRequest for mismatched worker mail env, got {err:?}"
        );
    }

    assert_eq!(
        non_stream_requests_ref.load(Ordering::Acquire),
        0,
        "invalid env commands must fail before touching the Unix socket"
    );

    client.shutdown();
    server.abort();
}

#[tokio::test]
async fn connect_retrying_transitions_connected_and_receives_deltas_once_daemon_starts() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = daemon_cfg(&dir, "local");
    let socket_path = cfg.socket_path.clone();

    let client = LocalDaemonClient::connect_retrying(socket_path.clone());
    let mut sub = client.subscribe_window();
    assert!(!sub.is_connected());

    let daemon = DaemonHandle::start(cfg).await.unwrap();
    let ev = timeout(Duration::from_secs(3), sub.recv_event())
        .await
        .expect("timed out waiting for ResyncRequired")
        .expect("stream closed");
    assert_eq!(ev, ClientStreamEvent::ResyncRequired);
    assert!(sub.is_connected());
    daemon
        .create_test_thread("th-retry", "feat/retry")
        .await
        .unwrap();

    let local = EnvironmentId::local();
    client
        .send_command(
            &local,
            RpcCommand::AppendPrompt {
                thread_ref: GlobalThreadRef::new(local.clone(), ThreadId::from("th-retry")),
                text: "after reconnect".to_owned(),
                trigger_source: TriggerSource::Operator,
            },
        )
        .await
        .expect("append prompt after reconnect");

    let mut saw_prompt = false;
    timeout(Duration::from_secs(3), async {
        while !saw_prompt {
            let ev = recv_delta_within(&mut sub, 2).await;
            if matches!(
                ev.body,
                TimelineEventBody::PromptAppended { ref text, .. } if text == "after reconnect"
            ) {
                saw_prompt = true;
            }
        }
    })
    .await
    .expect("reconnected client must receive live deltas");

    client.shutdown();
    daemon.shutdown().await;
}
