use std::io::Read;
use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

use flate2::read::GzDecoder;
use nacson_daemon::{DaemonConfig, DaemonError, DaemonHandle, UnixRpcClient};
use nacson_proto::{
    DriverKind, EnvironmentId, GlobalThreadRef, RpcCommand, RpcError, RpcResponse, SeqCursor,
    ThreadId, ThreadKind, ThreadSummary, TimelineEvent, TimelinePage, TriggerSource,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UnixStream};

fn loopback_client() -> reqwest::Client {
    reqwest::Client::builder().no_proxy().build().unwrap()
}

#[tokio::test]
async fn two_nacsond_nodes_sync_summaries_honor_etag_304_and_enforce_0600_socket_and_no_store_probes() {
    use std::os::unix::fs::PermissionsExt;
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();

    let remote_b = nacson_daemon::DaemonHandle::start(nacson_daemon::DaemonConfig {
        state_dir: dir_b.path().to_path_buf(),
        socket_path: dir_b.path().join("nacsond.sock"),
        loopback_port: 0,
        environment_id: nacson_proto::EnvironmentId::from("zotDebian"),
    }).await.unwrap();

    let local_a = nacson_daemon::DaemonHandle::start(nacson_daemon::DaemonConfig {
        state_dir: dir_a.path().to_path_buf(),
        socket_path: dir_a.path().join("nacsond.sock"),
        loopback_port: 0,
        environment_id: nacson_proto::EnvironmentId::local(),
    }).await.unwrap();

    let sock_mode = std::fs::metadata(dir_a.path().join("nacsond.sock")).unwrap().permissions().mode() & 0o777;
    assert_eq!(sock_mode, 0o600);

    let health = loopback_client()
        .get(format!("http://127.0.0.1:{}/api/health", remote_b.loopback_port()))
        .header("If-None-Match", "*")
        .send().await.unwrap();
    assert_eq!(health.status(), 200);
    assert_eq!(health.headers().get("cache-control").unwrap(), "no-store");

    local_a.attach_loopback_peer("zotDebian", remote_b.loopback_port(), remote_b.issue_pair_token()).await.unwrap();
    remote_b.create_test_thread("wt-remote-1", "feat/ssh-port").await.unwrap();
    local_a.sync_once().await.unwrap();

    let catalog_resp = loopback_client()
        .get(format!("http://127.0.0.1:{}/api/catalog", local_a.loopback_port()))
        .header("Accept-Encoding", "zstd")
        .send().await.unwrap();
    assert_eq!(catalog_resp.status(), 200);
    assert_eq!(catalog_resp.headers().get("content-encoding").unwrap(), "zstd");
    assert_eq!(
        catalog_resp.headers().get("cache-control").unwrap(),
        "public, no-cache"
    );
    assert_eq!(
        catalog_resp.headers().get("vary").unwrap(),
        "Accept-Encoding"
    );
    let etag = catalog_resp.headers().get("etag").unwrap().to_str().unwrap().to_string();
    let compressed = catalog_resp.bytes().await.unwrap();
    let decoded = zstd::decode_all(compressed.as_ref()).unwrap();
    let summaries: Vec<ThreadSummary> = serde_json::from_slice(&decoded).unwrap();
    assert!(
        summaries
            .iter()
            .any(|s| s.thread_ref.environment_id.as_str() == "zotDebian"
                && s.thread_ref.thread_id.as_str() == "wt-remote-1"),
        "expected synced remote summary in merged catalog: {summaries:?}"
    );

    let hit_304 = loopback_client()
        .get(format!("http://127.0.0.1:{}/api/catalog", local_a.loopback_port()))
        .header("If-None-Match", format!("\"old\", {etag}"))
        .send().await.unwrap();
    assert_eq!(hit_304.status(), 304);
    assert!(hit_304.bytes().await.unwrap().is_empty());

    local_a.shutdown().await;
    remote_b.shutdown().await;
}

#[tokio::test]
async fn history_endpoint_negotiates_gzip_zstd_and_multi_etag_304_and_returns_404_no_store() {
    let dir = tempfile::tempdir().unwrap();
    let node = DaemonHandle::start(DaemonConfig {
        state_dir: dir.path().to_path_buf(),
        socket_path: dir.path().join("nacsond.sock"),
        loopback_port: 0,
        environment_id: EnvironmentId::local(),
    })
    .await
    .unwrap();

    node.create_test_thread("hist-1", "feat/hist").await.unwrap();
    let client = loopback_client();
    let url = format!("http://127.0.0.1:{}/api/threads/hist-1/history", node.loopback_port());

    let gzip_resp = client
        .get(&url)
        .header("Accept-Encoding", "zstd;q=0, gzip;q=0.9")
        .send()
        .await
        .unwrap();
    assert_eq!(gzip_resp.status(), 200);
    assert_eq!(gzip_resp.headers().get("content-encoding").unwrap(), "gzip");
    assert_eq!(gzip_resp.headers().get("cache-control").unwrap(), "public, no-cache");
    assert_eq!(gzip_resp.headers().get("vary").unwrap(), "Accept-Encoding");
    let etag = gzip_resp.headers().get("etag").unwrap().to_str().unwrap().to_string();
    let gz_bytes = gzip_resp.bytes().await.unwrap();
    let mut json_buf = Vec::new();
    GzDecoder::new(gz_bytes.as_ref()).read_to_end(&mut json_buf).unwrap();
    let page: TimelinePage = serde_json::from_slice(&json_buf).unwrap();
    assert_eq!(page.thread_ref.thread_id.as_str(), "hist-1");
    assert_eq!(page.events.len(), 1);
    assert_eq!(etag, page.history_etag.as_str());

    let page_etag_304 = client
        .get(&url)
        .header("If-None-Match", page.history_etag.as_str())
        .send()
        .await
        .unwrap();
    assert_eq!(page_etag_304.status(), 304);
    assert!(page_etag_304.bytes().await.unwrap().is_empty());

    let zstd_resp = client
        .get(&url)
        .header("Accept-Encoding", "zstd")
        .send()
        .await
        .unwrap();
    assert_eq!(zstd_resp.status(), 200);
    assert_eq!(zstd_resp.headers().get("content-encoding").unwrap(), "zstd");
    assert_eq!(zstd_resp.headers().get("etag").unwrap().to_str().unwrap(), etag);
    let zstd_decoded = zstd::decode_all(zstd_resp.bytes().await.unwrap().as_ref()).unwrap();
    let page_zstd: TimelinePage = serde_json::from_slice(&zstd_decoded).unwrap();
    assert_eq!(page_zstd, page);

    let hit_304 = client
        .get(&url)
        .header("If-None-Match", format!("\"stale\", W/{etag}"))
        .header("Accept-Encoding", "zstd")
        .send()
        .await
        .unwrap();
    assert_eq!(hit_304.status(), 304);
    assert_eq!(hit_304.headers().get("cache-control").unwrap(), "public, no-cache");
    assert_eq!(hit_304.headers().get("vary").unwrap(), "Accept-Encoding");
    assert_eq!(hit_304.headers().get("etag").unwrap().to_str().unwrap(), etag);
    assert!(hit_304.bytes().await.unwrap().is_empty());

    let missing = client
        .get(format!("http://127.0.0.1:{}/api/threads/no-such/history", node.loopback_port()))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 404);
    assert_eq!(missing.headers().get("cache-control").unwrap(), "no-store");

    let bad_query = client
        .get(format!("{url}?before_seq=not-a-number"))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_query.status(), 400);
    assert_eq!(bad_query.headers().get("cache-control").unwrap(), "no-store");

    node.shutdown().await;
}

#[tokio::test]
async fn pair_endpoint_rejects_invalid_and_replayed_tokens_with_401_no_store() {
    let dir = tempfile::tempdir().unwrap();
    let node = DaemonHandle::start(DaemonConfig {
        state_dir: dir.path().to_path_buf(),
        socket_path: dir.path().join("nacsond.sock"),
        loopback_port: 0,
        environment_id: EnvironmentId::from("remote-pair"),
    })
    .await
    .unwrap();

    let token = node.issue_pair_token();
    let url = format!("http://127.0.0.1:{}/api/pair", node.loopback_port());
    let client = loopback_client();

    let bad = client
        .post(&url)
        .header("If-None-Match", "*")
        .json(&serde_json::json!({ "token": "00".repeat(32) }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), 401);
    assert_eq!(bad.headers().get("cache-control").unwrap(), "no-store");

    let ok = client
        .post(&url)
        .header("If-None-Match", "*")
        .json(&serde_json::json!({ "token": token, "peer_node_id": "node-a" }))
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), 200);
    assert_eq!(ok.headers().get("cache-control").unwrap(), "no-store");

    let replay = client
        .post(&url)
        .header("If-None-Match", "*")
        .json(&serde_json::json!({ "token": token, "peer_node_id": "node-a" }))
        .send()
        .await
        .unwrap();
    assert_eq!(replay.status(), 401);
    assert_eq!(replay.headers().get("cache-control").unwrap(), "no-store");

    node.shutdown().await;
}

#[tokio::test]
async fn daemon_refuses_non_loopback_bind_address() {
    let dir = tempfile::tempdir().unwrap();
    let err = DaemonHandle::start_on_addr(
        DaemonConfig {
            state_dir: dir.path().to_path_buf(),
            socket_path: dir.path().join("nacsond.sock"),
            loopback_port: 0,
            environment_id: EnvironmentId::local(),
        },
        IpAddr::V4(Ipv4Addr::UNSPECIFIED),
    )
    .await
    .err()
    .expect("expected non-loopback bind rejection");
    assert!(
        matches!(err, DaemonError::NonLoopbackBind(ip) if ip == IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
        "unexpected error: {err:?}"
    );
}

#[tokio::test]
async fn unix_rpc_roundtrip_streams_deltas_rejects_oversized_frame_and_fails_fast_when_peer_offline() {
    use std::os::unix::fs::PermissionsExt;

    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let sock_dir_a = dir_a.path().join("run");
    let sock_path_a = sock_dir_a.join("nacsond.sock");

    let remote_b = DaemonHandle::start(DaemonConfig {
        state_dir: dir_b.path().to_path_buf(),
        socket_path: dir_b.path().join("nacsond.sock"),
        loopback_port: 0,
        environment_id: EnvironmentId::from("zotDebian"),
    })
    .await
    .unwrap();

    let local_a = DaemonHandle::start(DaemonConfig {
        state_dir: dir_a.path().to_path_buf(),
        socket_path: sock_path_a.clone(),
        loopback_port: 0,
        environment_id: EnvironmentId::local(),
    })
    .await
    .unwrap();

    let dir_mode = std::fs::metadata(&sock_dir_a).unwrap().permissions().mode() & 0o777;
    assert_eq!(dir_mode, 0o700);
    let sock_mode = std::fs::metadata(&sock_path_a).unwrap().permissions().mode() & 0o777;
    assert_eq!(sock_mode, 0o600);

    let (replay, mut stream) = UnixRpcClient::subscribe_deltas(&sock_path_a, SeqCursor(0))
        .await
        .unwrap();
    assert!(replay.is_empty());

    let create_resp = UnixRpcClient::send_command(
        &sock_path_a,
        &RpcCommand::CreateThread {
            thread_id: ThreadId::from("local-1"),
            title: "Local RPC thread".into(),
            kind: ThreadKind::BotSession {
                profile: "assistant".into(),
                driver: DriverKind::ClaudeStreamJson {
                    binary: "claude".into(),
                },
                tokens_used: 0,
                handoff_at_tokens: 120_000,
            },
            provenance: None,
            pinned: true,
        },
    )
    .await
    .unwrap();
    let created_seq = match create_resp {
        RpcResponse::Ack { seq } => seq,
        other => panic!("expected Ack, got {other:?}"),
    };

    let live_created = tokio::time::timeout(Duration::from_secs(2), stream.next_event())
        .await
        .unwrap()
        .unwrap()
        .expect("expected live ThreadCreated delta");
    assert_eq!(live_created.seq, created_seq);

    let prompt_resp = UnixRpcClient::send_command(
        &sock_path_a,
        &RpcCommand::AppendPrompt {
            thread_ref: GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("local-1")),
            text: "hello rpc".into(),
            trigger_source: TriggerSource::Operator,
        },
    )
    .await
    .unwrap();
    let prompt_seq = match prompt_resp {
        RpcResponse::Ack { seq } => seq,
        other => panic!("expected Ack, got {other:?}"),
    };
    assert!(prompt_seq > created_seq);

    let live_prompt = tokio::time::timeout(Duration::from_secs(2), stream.next_event())
        .await
        .unwrap()
        .unwrap()
        .expect("expected live PromptAppended delta");
    assert_eq!(live_prompt.seq, prompt_seq);

    let mut raw = UnixStream::connect(&sock_path_a).await.unwrap();
    let oversized_len: u32 = 16 * 1024 * 1024 + 1;
    raw.write_all(&oversized_len.to_be_bytes()).await.unwrap();
    raw.flush().await.unwrap();
    let resp_len = raw.read_u32().await.unwrap() as usize;
    let mut resp_buf = vec![0u8; resp_len];
    raw.read_exact(&mut resp_buf).await.unwrap();
    let oversized_resp: RpcResponse = postcard::from_bytes(&resp_buf).unwrap();
    assert!(matches!(
        oversized_resp,
        RpcResponse::Error(RpcError::InvalidRequest(_))
    ));

    local_a
        .attach_loopback_peer("zotDebian", remote_b.loopback_port(), remote_b.issue_pair_token())
        .await
        .unwrap();
    remote_b
        .create_test_thread("wt-remote-offline", "feat/offline")
        .await
        .unwrap();
    local_a.sync_once().await.unwrap();
    remote_b.shutdown().await;
    local_a.set_peer_online(&EnvironmentId::from("zotDebian"), false);

    let cat_resp = UnixRpcClient::send_command(&sock_path_a, &RpcCommand::GetCatalog)
        .await
        .unwrap();
    match cat_resp {
        RpcResponse::Catalog { summaries, .. } => {
            assert!(summaries
                .iter()
                .any(|s| s.thread_ref.thread_id.as_str() == "wt-remote-offline"));
            assert!(summaries
                .iter()
                .any(|s| s.thread_ref.thread_id.as_str() == "local-1"));
        }
        other => panic!("expected Catalog, got {other:?}"),
    }

    let fail_fast = UnixRpcClient::send_command(
        &sock_path_a,
        &RpcCommand::AppendPrompt {
            thread_ref: GlobalThreadRef::new(
                EnvironmentId::from("zotDebian"),
                ThreadId::from("wt-remote-offline"),
            ),
            text: "should fail fast".into(),
            trigger_source: TriggerSource::Operator,
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        fail_fast,
        RpcResponse::Error(RpcError::EnvironmentOffline { ref environment_id })
            if environment_id.as_str() == "zotDebian"
    ));

    local_a.shutdown().await;
    assert!(!sock_path_a.exists(), "socket should be unlinked on shutdown");
}

#[tokio::test]
async fn websocket_events_stream_replays_and_delivers_live_deltas() {
    let dir = tempfile::tempdir().unwrap();
    let node = DaemonHandle::start(DaemonConfig {
        state_dir: dir.path().to_path_buf(),
        socket_path: dir.path().join("nacsond.sock"),
        loopback_port: 0,
        environment_id: EnvironmentId::local(),
    })
    .await
    .unwrap();

    let first_seq = node.create_test_thread("ws-1", "feat/ws").await.unwrap();
    let mut stream = TcpStream::connect(("127.0.0.1", node.loopback_port()))
        .await
        .unwrap();
    let handshake = format!(
        "GET /api/events/ws?since=0 HTTP/1.1\r\n\
         Host: 127.0.0.1:{}\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Sec-WebSocket-Version: 13\r\n\r\n",
        node.loopback_port()
    );
    stream.write_all(handshake.as_bytes()).await.unwrap();

    let mut header_buf = Vec::new();
    let mut byte = [0u8; 1];
    while !header_buf.ends_with(b"\r\n\r\n") {
        assert_eq!(stream.read(&mut byte).await.unwrap(), 1);
        header_buf.push(byte[0]);
        assert!(header_buf.len() < 8192);
    }
    let header_str = String::from_utf8(header_buf).unwrap();
    assert!(header_str.starts_with("HTTP/1.1 101"), "unexpected handshake: {header_str}");

    let replay_event = read_ws_text_event(&mut stream).await;
    assert_eq!(replay_event.seq, first_seq);
    assert_eq!(replay_event.thread_ref.thread_id.as_str(), "ws-1");

    let second_seq = node.create_test_thread("ws-2", "feat/ws-2").await.unwrap();
    let live_event = read_ws_text_event(&mut stream).await;
    assert_eq!(live_event.seq, second_seq);
    assert_eq!(live_event.thread_ref.thread_id.as_str(), "ws-2");

    drop(stream);
    node.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn daemon_rejects_symlink_socket_path() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("target.sock");
    let link = dir.path().join("nacsond.sock");
    std::os::unix::fs::symlink(&target, &link).unwrap();

    let err = DaemonHandle::start(DaemonConfig {
        state_dir: dir.path().to_path_buf(),
        socket_path: link,
        loopback_port: 0,
        environment_id: EnvironmentId::local(),
    })
    .await
    .err()
    .expect("expected symlink socket path rejection");
    assert!(matches!(err, DaemonError::UnsafeSocketPath(_)), "got {err:?}");
}

#[cfg(unix)]
#[tokio::test]
async fn daemon_cleans_stale_socket_and_rejects_live_socket_conflict() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("nacsond.sock");
    {
        let stale = std::os::unix::net::UnixListener::bind(&sock_path).unwrap();
        drop(stale);
    }
    assert!(sock_path.exists());

    let first = DaemonHandle::start(DaemonConfig {
        state_dir: dir.path().to_path_buf(),
        socket_path: sock_path.clone(),
        loopback_port: 0,
        environment_id: EnvironmentId::local(),
    })
    .await
    .unwrap();
    assert_eq!(
        std::fs::metadata(&sock_path).unwrap().permissions().mode() & 0o777,
        0o600
    );

    let err = DaemonHandle::start(DaemonConfig {
        state_dir: dir.path().to_path_buf(),
        socket_path: sock_path.clone(),
        loopback_port: 0,
        environment_id: EnvironmentId::local(),
    })
    .await
    .err()
    .expect("expected live socket conflict");
    assert!(matches!(err, DaemonError::SocketInUse(_)), "got {err:?}");
    assert!(sock_path.exists(), "live socket must remain intact");

    first.shutdown().await;
    assert!(!sock_path.exists(), "owned socket should be unlinked on shutdown");
}

#[tokio::test]
async fn history_does_not_cache_future_before_seq_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let node = DaemonHandle::start(DaemonConfig {
        state_dir: dir.path().to_path_buf(),
        socket_path: dir.path().join("nacsond.sock"),
        loopback_port: 0,
        environment_id: EnvironmentId::local(),
    })
    .await
    .unwrap();

    node.create_test_thread("hist-future", "feat/future")
        .await
        .unwrap();

    let client = loopback_client();
    let url = format!(
        "http://127.0.0.1:{}/api/threads/hist-future/history?before_seq=999999",
        node.loopback_port()
    );
    let first_resp = client.get(&url).send().await.unwrap();
    assert_eq!(first_resp.status(), 200);
    let first_etag = first_resp
        .headers()
        .get("etag")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let first_page: TimelinePage = serde_json::from_slice(&first_resp.bytes().await.unwrap()).unwrap();
    assert_eq!(first_page.events.len(), 1);

    let prompt_seq = match UnixRpcClient::send_command(
        node.socket_path(),
        &RpcCommand::AppendPrompt {
            thread_ref: GlobalThreadRef::new(EnvironmentId::local(), ThreadId::from("hist-future")),
            text: "after future cursor".into(),
            trigger_source: TriggerSource::Operator,
        },
    )
    .await
    .unwrap()
    {
        RpcResponse::Ack { seq } => seq,
        other => panic!("expected Ack, got {other:?}"),
    };
    assert!(prompt_seq.0 < 999_999);

    let second_resp = client.get(&url).send().await.unwrap();
    assert_eq!(second_resp.status(), 200);
    let second_etag = second_resp
        .headers()
        .get("etag")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let second_page: TimelinePage = serde_json::from_slice(&second_resp.bytes().await.unwrap()).unwrap();
    assert_eq!(
        second_page.events.len(),
        2,
        "future before_seq cursor must not stay cached after new events arrive"
    );
    assert!(second_page.events.iter().any(|event| event.seq == prompt_seq));
    assert_ne!(second_etag, first_etag);

    node.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn daemon_cleans_unix_socket_when_startup_fails_after_bind() {
    let occupied = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let occupied_port = occupied.local_addr().unwrap().port();
    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("nacsond.sock");

    let err = DaemonHandle::start(DaemonConfig {
        state_dir: dir.path().to_path_buf(),
        socket_path: sock_path.clone(),
        loopback_port: occupied_port,
        environment_id: EnvironmentId::local(),
    })
    .await
    .err()
    .expect("expected startup failure when loopback port is occupied");
    assert!(matches!(err, DaemonError::Io(_)), "got {err:?}");
    assert!(
        !sock_path.exists(),
        "unix socket must be cleaned up when startup fails after bind"
    );
    drop(occupied);
}

#[tokio::test]
async fn remote_history_requires_env_on_thread_id_collision_and_validates_env_query() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let dir_local = tempfile::tempdir().unwrap();

    let remote_a = DaemonHandle::start(DaemonConfig {
        state_dir: dir_a.path().to_path_buf(),
        socket_path: dir_a.path().join("nacsond.sock"),
        loopback_port: 0,
        environment_id: EnvironmentId::from("envA"),
    })
    .await
    .unwrap();
    let remote_b = DaemonHandle::start(DaemonConfig {
        state_dir: dir_b.path().to_path_buf(),
        socket_path: dir_b.path().join("nacsond.sock"),
        loopback_port: 0,
        environment_id: EnvironmentId::from("envB"),
    })
    .await
    .unwrap();
    let local = DaemonHandle::start(DaemonConfig {
        state_dir: dir_local.path().to_path_buf(),
        socket_path: dir_local.path().join("nacsond.sock"),
        loopback_port: 0,
        environment_id: EnvironmentId::local(),
    })
    .await
    .unwrap();

    remote_a.create_test_thread("shared-1", "feat/a").await.unwrap();
    remote_b.create_test_thread("shared-1", "feat/b").await.unwrap();
    let _ = UnixRpcClient::send_command(
        remote_a.socket_path(),
        &RpcCommand::AppendPrompt {
            thread_ref: GlobalThreadRef::new(EnvironmentId::from("envA"), ThreadId::from("shared-1")),
            text: "prompt from envA".into(),
            trigger_source: TriggerSource::Operator,
        },
    )
    .await
    .unwrap();
    let _ = UnixRpcClient::send_command(
        remote_b.socket_path(),
        &RpcCommand::AppendPrompt {
            thread_ref: GlobalThreadRef::new(EnvironmentId::from("envB"), ThreadId::from("shared-1")),
            text: "prompt from envB".into(),
            trigger_source: TriggerSource::Operator,
        },
    )
    .await
    .unwrap();

    local
        .attach_loopback_peer("envA", remote_a.loopback_port(), remote_a.issue_pair_token())
        .await
        .unwrap();
    local
        .attach_loopback_peer("envB", remote_b.loopback_port(), remote_b.issue_pair_token())
        .await
        .unwrap();

    for env_name in ["envA", "envB"] {
        let resp = UnixRpcClient::send_command(
            local.socket_path(),
            &RpcCommand::GetHistoryPage {
                thread_ref: GlobalThreadRef::new(
                    EnvironmentId::from(env_name),
                    ThreadId::from("shared-1"),
                ),
                before_seq: None,
            },
        )
        .await
        .unwrap();
        assert!(matches!(resp, RpcResponse::HistoryPage(_)), "got {resp:?}");
    }

    let client = loopback_client();
    let base = format!(
        "http://127.0.0.1:{}/api/threads/shared-1/history",
        local.loopback_port()
    );

    let conflict = client.get(&base).send().await.unwrap();
    assert_eq!(conflict.status(), 409);
    assert_eq!(conflict.headers().get("cache-control").unwrap(), "no-store");

    let env_a_resp = client.get(format!("{base}?env=envA")).send().await.unwrap();
    assert_eq!(env_a_resp.status(), 200);
    let page_a: TimelinePage = serde_json::from_slice(&env_a_resp.bytes().await.unwrap()).unwrap();
    assert_eq!(page_a.thread_ref.environment_id.as_str(), "envA");
    assert!(format!("{page_a:?}").contains("prompt from envA"));

    let env_b_resp = client.get(format!("{base}?env=envB")).send().await.unwrap();
    assert_eq!(env_b_resp.status(), 200);
    let page_b: TimelinePage = serde_json::from_slice(&env_b_resp.bytes().await.unwrap()).unwrap();
    assert_eq!(page_b.thread_ref.environment_id.as_str(), "envB");
    assert!(format!("{page_b:?}").contains("prompt from envB"));

    for bad_query in ["?env=", "?env", "?env=envA&env=envB"] {
        let resp = client.get(format!("{base}{bad_query}")).send().await.unwrap();
        assert_eq!(resp.status(), 400, "expected 400 for {bad_query}");
        assert_eq!(resp.headers().get("cache-control").unwrap(), "no-store");
    }

    let local_only = client.get(format!("{base}?env=local")).send().await.unwrap();
    assert_eq!(local_only.status(), 404);
    assert_eq!(local_only.headers().get("cache-control").unwrap(), "no-store");

    let missing_env = client.get(format!("{base}?env=envC")).send().await.unwrap();
    assert_eq!(missing_env.status(), 404);
    assert_eq!(missing_env.headers().get("cache-control").unwrap(), "no-store");

    local.shutdown().await;
    remote_a.shutdown().await;
    remote_b.shutdown().await;
}

async fn read_ws_text_event(stream: &mut TcpStream) -> TimelineEvent {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let b0 = stream.read_u8().await.unwrap();
            let b1 = stream.read_u8().await.unwrap();
            let opcode = b0 & 0x0f;
            let masked = (b1 & 0x80) != 0;
            assert!(!masked, "server websocket frames must not be masked");
            let mut len = (b1 & 0x7f) as usize;
            if len == 126 {
                len = stream.read_u16().await.unwrap() as usize;
            } else if len == 127 {
                len = stream.read_u64().await.unwrap() as usize;
            }
            let mut payload = vec![0u8; len];
            stream.read_exact(&mut payload).await.unwrap();
            if opcode == 0x1 {
                return serde_json::from_slice(&payload).unwrap();
            }
            assert_ne!(opcode, 0x8, "unexpected websocket close frame");
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn subscribe_deltas_truncation_closes_ws_1013_and_rejects_unix_rpc() {
    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("nacsond.sock");
    let node = DaemonHandle::start(DaemonConfig {
        state_dir: dir.path().to_path_buf(),
        socket_path: sock_path.clone(),
        loopback_port: 0,
        environment_id: EnvironmentId::local(),
    })
    .await
    .unwrap();

    node.create_test_thread("ws-trunc", "feat/ws-trunc").await.unwrap();

    let db_path = dir.path().join("state.db");
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    conn.execute_batch("BEGIN").unwrap();
    for i in 2..=1_005i64 {
        let body_json = serde_json::to_string(&nacson_proto::TimelineEventBody::PromptAppended {
            text: format!("ev {i}"),
            trigger_source: TriggerSource::Operator,
        })
        .unwrap();
        conn.execute(
            "INSERT INTO events (thread_id, timestamp_ms, body_json) VALUES (?1, ?2, ?3)",
            rusqlite::params!["ws-trunc", i, body_json],
        )
        .unwrap();
    }
    conn.execute_batch("COMMIT").unwrap();
    drop(conn);

    let mut stream = TcpStream::connect(("127.0.0.1", node.loopback_port()))
        .await
        .unwrap();
    let handshake = format!(
        "GET /api/events/ws?since=0 HTTP/1.1\r\n\
         Host: 127.0.0.1:{}\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Sec-WebSocket-Version: 13\r\n\r\n",
        node.loopback_port()
    );
    stream.write_all(handshake.as_bytes()).await.unwrap();
    let mut header_buf = Vec::new();
    let mut byte = [0u8; 1];
    while !header_buf.ends_with(b"\r\n\r\n") {
        assert_eq!(stream.read(&mut byte).await.unwrap(), 1);
        header_buf.push(byte[0]);
        assert!(header_buf.len() < 8192);
    }
    let header_str = String::from_utf8(header_buf).unwrap();
    assert!(header_str.starts_with("HTTP/1.1 101"), "unexpected handshake: {header_str}");

    let (code, reason) = tokio::time::timeout(Duration::from_secs(2), async {
        let b0 = stream.read_u8().await.unwrap();
        let b1 = stream.read_u8().await.unwrap();
        assert_eq!(b0 & 0x0f, 0x8, "expected websocket close frame");
        assert_eq!(b1 & 0x80, 0, "server websocket frames must not be masked");
        let len = (b1 & 0x7f) as usize;
        let mut payload = vec![0u8; len];
        stream.read_exact(&mut payload).await.unwrap();
        let code = u16::from_be_bytes([payload[0], payload[1]]);
        let reason = String::from_utf8(payload[2..].to_vec()).unwrap();
        (code, reason)
    })
    .await
    .unwrap();
    assert_eq!(code, 1013);
    assert_eq!(reason, "replay_truncated:resync_required");

    let rpc_err = match UnixRpcClient::subscribe_deltas(&sock_path, SeqCursor(0)).await {
        Ok(_) => panic!("expected DeltaReplayTruncated error for truncated replay window"),
        Err(err) => err,
    };
    assert!(
        matches!(
            rpc_err,
            DaemonError::Rpc(RpcError::DeltaReplayTruncated {
                latest_seq: SeqCursor(1_005)
            })
        ),
        "unexpected rpc error: {rpc_err:?}"
    );

    node.shutdown().await;
}
