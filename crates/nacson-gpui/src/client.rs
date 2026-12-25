mod mock;

use std::collections::{HashMap, VecDeque};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nacson_proto::{
    EnvironmentId, Etag, GlobalThreadRef, RpcCommand, RpcError, RpcResponse, SeqCursor,
    ThreadSummary, TimelineEvent, TimelinePage, WorkerMail,
};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

pub const MAX_CLIENT_FRAME_BYTES: usize = 16 * 1024 * 1024;
const MAX_CACHED_HISTORY_PAGES: usize = 256;
const WINDOW_CHANNEL_CAPACITY: usize = 1024;
const INITIAL_RECONNECT_BACKOFF: Duration = Duration::from_millis(20);
const MAX_RECONNECT_BACKOFF: Duration = Duration::from_millis(1000);

type HistoryKey = (GlobalThreadRef, Option<SeqCursor>);

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("rpc error: {0}")]
    Rpc(#[from] RpcError),
    #[error("unexpected response: {0}")]
    UnexpectedResponse(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientStreamEvent {
    Delta(Box<TimelineEvent>),
    ResyncRequired,
}

struct CachedCatalog {
    etag: Etag,
    summaries: Arc<Vec<ThreadSummary>>,
}

struct CachedPage {
    etag: Etag,
    page: Arc<TimelinePage>,
}

struct HistoryCache {
    entries: HashMap<HistoryKey, CachedPage>,
    order: VecDeque<HistoryKey>,
    limit: usize,
}

impl HistoryCache {
    fn new(limit: usize) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            limit: limit.max(1),
        }
    }

    fn get_etag(&self, key: &HistoryKey) -> Option<Etag> {
        self.entries.get(key).map(|entry| entry.etag.clone())
    }

    fn get_if_etag_matches(&mut self, key: &HistoryKey, etag: &Etag) -> Option<Arc<TimelinePage>> {
        let page = self
            .entries
            .get(key)
            .filter(|entry| &entry.etag == etag)
            .map(|entry| Arc::clone(&entry.page))?;
        self.touch(key);
        Some(page)
    }

    fn insert(&mut self, key: HistoryKey, page: Arc<TimelinePage>) {
        if !self.entries.contains_key(&key) {
            if self.entries.len() >= self.limit
                && let Some(evicted) = self.order.pop_front()
            {
                self.entries.remove(&evicted);
            }
            self.order.push_back(key.clone());
        } else {
            self.touch(&key);
        }
        let etag = page.history_etag.clone();
        self.entries.insert(key, CachedPage { etag, page });
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
    }

    fn touch(&mut self, key: &HistoryKey) {
        if let Some(pos) = self.order.iter().position(|existing| existing == key) {
            self.order.remove(pos);
        }
        self.order.push_back(key.clone());
    }
}

struct SubscriberSlot {
    tx: mpsc::Sender<ClientStreamEvent>,
    resync_pending: Arc<AtomicBool>,
}

struct Subscribers {
    next_id: u64,
    slots: HashMap<u64, SubscriberSlot>,
}

struct ClientShared {
    socket_path: PathBuf,
    catalog_cache: Mutex<Option<CachedCatalog>>,
    history_cache: Mutex<HistoryCache>,
    subscribers: Mutex<Subscribers>,
    last_seen_seq: AtomicU64,
    connected: AtomicBool,
}

impl ClientShared {
    fn new(socket_path: PathBuf) -> Self {
        Self {
            socket_path,
            catalog_cache: Mutex::new(None),
            history_cache: Mutex::new(HistoryCache::new(MAX_CACHED_HISTORY_PAGES)),
            subscribers: Mutex::new(Subscribers {
                next_id: 0,
                slots: HashMap::new(),
            }),
            last_seen_seq: AtomicU64::new(0),
            connected: AtomicBool::new(false),
        }
    }

    fn last_seen_seq(&self) -> SeqCursor {
        SeqCursor(self.last_seen_seq.load(Ordering::Acquire))
    }

    fn advance_seq(&self, seq: u64) -> bool {
        let prev = self.last_seen_seq.fetch_max(seq, Ordering::AcqRel);
        seq > prev
    }

    fn invalidate_caches(&self) {
        *self.catalog_cache.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.history_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    fn fan_out(&self, event: ClientStreamEvent) {
        let mut subs = self.subscribers.lock().unwrap_or_else(|e| e.into_inner());
        subs.slots.retain(|_, slot| match slot.tx.try_send(event.clone()) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                slot.resync_pending.store(true, Ordering::Release);
                true
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        });
    }

    fn apply_and_fan_out(&self, event: TimelineEvent) {
        if self.advance_seq(event.seq.0) {
            self.fan_out(ClientStreamEvent::Delta(Box::new(event)));
        }
    }

    async fn resync_after_truncation(&self, latest_seq: SeqCursor) -> bool {
        self.invalidate_caches();
        let Ok(RpcResponse::Catalog { summaries, etag }) = rpc_roundtrip(
            &self.socket_path,
            &RpcCommand::GetCatalogConditional {
                if_none_match: None,
            },
        )
        .await
        else {
            return false;
        };
        let arc = Arc::new(summaries);
        let mut cache = self.catalog_cache.lock().unwrap_or_else(|e| e.into_inner());
        if cache.is_none() {
            *cache = Some(CachedCatalog {
                etag,
                summaries: arc,
            });
        }
        drop(cache);
        self.advance_seq(latest_seq.0);
        self.fan_out(ClientStreamEvent::ResyncRequired);
        true
    }
}

pub struct WindowSubscription {
    id: u64,
    rx: mpsc::Receiver<ClientStreamEvent>,
    resync_pending: Arc<AtomicBool>,
    shared: Arc<ClientShared>,
}

impl WindowSubscription {
    pub async fn recv(&mut self) -> Option<TimelineEvent> {
        loop {
            match self.recv_event().await? {
                ClientStreamEvent::Delta(event) => return Some(*event),
                ClientStreamEvent::ResyncRequired => continue,
            }
        }
    }

    pub async fn recv_event(&mut self) -> Option<ClientStreamEvent> {
        if self.resync_pending.swap(false, Ordering::AcqRel) {
            return Some(ClientStreamEvent::ResyncRequired);
        }
        self.rx.recv().await
    }

    pub fn is_connected(&self) -> bool {
        self.shared.connected.load(Ordering::Acquire)
    }
}

impl Drop for WindowSubscription {
    fn drop(&mut self) {
        self.shared
            .subscribers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .slots
            .remove(&self.id);
    }
}

pub struct LocalDaemonClient {
    shared: Arc<ClientShared>,
    shutdown_tx: watch::Sender<bool>,
    supervisor: Mutex<Option<JoinHandle<()>>>,
    _mock_server: Option<mock::MockServerHandle>,
}

impl LocalDaemonClient {
    pub async fn connect(socket_path: PathBuf) -> Result<Arc<Self>, ClientError> {
        Self::connect_with_mock(socket_path, None).await
    }

    async fn connect_with_mock(
        socket_path: PathBuf,
        mock_server: Option<mock::MockServerHandle>,
    ) -> Result<Arc<Self>, ClientError> {
        let shared = Arc::new(ClientShared::new(socket_path));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let initial_stream = match open_delta_stream(&shared.socket_path, SeqCursor(0)).await {
            Ok((stream, replay)) => {
                for event in replay {
                    shared.advance_seq(event.seq.0);
                }
                shared.connected.store(true, Ordering::Release);
                Some(stream)
            }
            Err(ClientError::Rpc(RpcError::DeltaReplayTruncated { latest_seq })) => {
                shared.resync_after_truncation(latest_seq).await;
                None
            }
            Err(err) => return Err(err),
        };

        let task_shared = Arc::clone(&shared);
        let handle = tokio::spawn(run_delta_supervisor(
            task_shared,
            initial_stream,
            shutdown_rx,
        ));

        Ok(Arc::new(Self {
            shared,
            shutdown_tx,
            supervisor: Mutex::new(Some(handle)),
            _mock_server: mock_server,
        }))
    }

    pub async fn mock_connected() -> Arc<Self> {
        let server = mock::MockServerHandle::start();
        let sock = server.socket_path().to_path_buf();
        Self::connect_with_mock(sock, Some(server))
            .await
            .expect("mock daemon socket must accept local connection")
    }

    pub fn disconnected(socket_path: PathBuf) -> Arc<Self> {
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        Arc::new(Self {
            shared: Arc::new(ClientShared::new(socket_path)),
            shutdown_tx,
            supervisor: Mutex::new(None),
            _mock_server: None,
        })
    }

    pub async fn fetch_catalog(&self) -> Result<Arc<Vec<ThreadSummary>>, ClientError> {
        for attempt in 0..2 {
            let if_none_match = if attempt == 0 {
                self.shared
                    .catalog_cache
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .as_ref()
                    .map(|cached| cached.etag.clone())
            } else {
                None
            };
            let cmd = RpcCommand::GetCatalogConditional { if_none_match };
            match rpc_roundtrip(&self.shared.socket_path, &cmd).await? {
                RpcResponse::NotModified { etag } => {
                    let cached = self
                        .shared
                        .catalog_cache
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .as_ref()
                        .filter(|entry| entry.etag == etag)
                        .map(|entry| Arc::clone(&entry.summaries));
                    if let Some(summaries) = cached {
                        return Ok(summaries);
                    }
                    if attempt == 1 {
                        return Err(ClientError::UnexpectedResponse(
                            "NotModified received without matching cached catalog".into(),
                        ));
                    }
                }
                RpcResponse::Catalog { summaries, etag } => {
                    let arc = Arc::new(summaries);
                    *self
                        .shared
                        .catalog_cache
                        .lock()
                        .unwrap_or_else(|e| e.into_inner()) = Some(CachedCatalog {
                        etag,
                        summaries: Arc::clone(&arc),
                    });
                    return Ok(arc);
                }
                RpcResponse::Error(err) => return Err(ClientError::Rpc(err)),
                other => {
                    return Err(ClientError::UnexpectedResponse(format!(
                        "expected Catalog or NotModified, got {other:?}"
                    )));
                }
            }
        }
        Err(ClientError::UnexpectedResponse(
            "catalog fetch retry exhausted".into(),
        ))
    }

    pub async fn fetch_thread_page(
        &self,
        thread: &GlobalThreadRef,
    ) -> Result<Arc<TimelinePage>, ClientError> {
        self.fetch_thread_page_before(thread, None).await
    }

    pub async fn fetch_thread_page_before(
        &self,
        thread: &GlobalThreadRef,
        before_seq: Option<SeqCursor>,
    ) -> Result<Arc<TimelinePage>, ClientError> {
        let key = (thread.clone(), before_seq);
        for attempt in 0..2 {
            let if_none_match = if attempt == 0 {
                self.shared
                    .history_cache
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get_etag(&key)
            } else {
                None
            };
            let cmd = RpcCommand::GetHistoryPageConditional {
                thread_ref: thread.clone(),
                before_seq,
                if_none_match,
            };
            match rpc_roundtrip(&self.shared.socket_path, &cmd).await? {
                RpcResponse::NotModified { etag } => {
                    let cached = self
                        .shared
                        .history_cache
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get_if_etag_matches(&key, &etag);
                    if let Some(page) = cached {
                        return Ok(page);
                    }
                    if attempt == 1 {
                        return Err(ClientError::UnexpectedResponse(format!(
                            "NotModified received without matching cached page for {thread}"
                        )));
                    }
                }
                RpcResponse::HistoryPage(page) => {
                    if page.thread_ref != *thread {
                        return Err(ClientError::UnexpectedResponse(format!(
                            "history page mismatch: expected {thread}, got {}",
                            page.thread_ref
                        )));
                    }
                    let arc = Arc::new(page);
                    self.shared
                        .history_cache
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(key, Arc::clone(&arc));
                    return Ok(arc);
                }
                RpcResponse::Error(err) => return Err(ClientError::Rpc(err)),
                other => {
                    return Err(ClientError::UnexpectedResponse(format!(
                        "expected HistoryPage or NotModified, got {other:?}"
                    )));
                }
            }
        }
        Err(ClientError::UnexpectedResponse(
            "history page fetch retry exhausted".into(),
        ))
    }

    pub async fn send_command(
        &self,
        env: &EnvironmentId,
        cmd: RpcCommand,
    ) -> Result<RpcResponse, RpcError> {
        validate_command_env(env, &cmd)?;
        let resp = rpc_roundtrip(&self.shared.socket_path, &cmd)
            .await
            .map_err(|err| RpcError::Transport(err.to_string()))?;
        match resp {
            RpcResponse::Error(err) => Err(err),
            other => Ok(other),
        }
    }

    pub fn subscribe_window(&self) -> WindowSubscription {
        let (tx, rx) = mpsc::channel(WINDOW_CHANNEL_CAPACITY);
        let resync_pending = Arc::new(AtomicBool::new(false));
        let mut subs = self
            .shared
            .subscribers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let id = subs.next_id;
        subs.next_id = subs.next_id.wrapping_add(1);
        subs.slots.insert(
            id,
            SubscriberSlot {
                tx,
                resync_pending: Arc::clone(&resync_pending),
            },
        );
        WindowSubscription {
            id,
            rx,
            resync_pending,
            shared: Arc::clone(&self.shared),
        }
    }

    pub fn active_subscriber_count(&self) -> usize {
        self.shared
            .subscribers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .slots
            .len()
    }

    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        self.shared.connected.store(false, Ordering::Release);
        if let Some(handle) = self
            .supervisor
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            handle.abort();
        }
        self.shared
            .subscribers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .slots
            .clear();
    }
}

impl Drop for LocalDaemonClient {
    fn drop(&mut self) {
        self.shutdown();
    }
}

async fn run_delta_supervisor(
    shared: Arc<ClientShared>,
    mut active_stream: Option<UnixStream>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut backoff = INITIAL_RECONNECT_BACKOFF;
    loop {
        if *shutdown_rx.borrow() {
            shared.connected.store(false, Ordering::Release);
            return;
        }

        let Some(mut stream) = active_stream.take() else {
            let since = shared.last_seen_seq();
            match open_delta_stream(&shared.socket_path, since).await {
                Ok((stream, replay)) => {
                    backoff = INITIAL_RECONNECT_BACKOFF;
                    shared.connected.store(true, Ordering::Release);
                    for event in replay {
                        shared.apply_and_fan_out(event);
                    }
                    active_stream = Some(stream);
                    continue;
                }
                Err(ClientError::Rpc(RpcError::DeltaReplayTruncated { latest_seq })) => {
                    shared.connected.store(false, Ordering::Release);
                    if shared.resync_after_truncation(latest_seq).await {
                        backoff = INITIAL_RECONNECT_BACKOFF;
                        continue;
                    }
                }
                Err(_) => {
                    shared.connected.store(false, Ordering::Release);
                }
            }

            tokio::select! {
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        shared.connected.store(false, Ordering::Release);
                        return;
                    }
                }
                _ = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(MAX_RECONNECT_BACKOFF);
            continue;
        };

        loop {
            let next = tokio::select! {
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        shared.connected.store(false, Ordering::Release);
                        return;
                    }
                    continue;
                }
                frame = read_event_frame(&mut stream) => frame,
            };
            match next {
                Ok(Some(event)) => shared.apply_and_fan_out(event),
                Ok(None) | Err(_) => {
                    shared.connected.store(false, Ordering::Release);
                    break;
                }
            }
        }
    }
}

async fn open_delta_stream(
    socket_path: &Path,
    since: SeqCursor,
) -> Result<(UnixStream, Vec<TimelineEvent>), ClientError> {
    let mut stream = UnixStream::connect(socket_path).await?;
    write_command_frame(&mut stream, &RpcCommand::SubscribeDeltas { since }).await?;
    let resp = read_response_frame(&mut stream)
        .await?
        .ok_or_else(|| ClientError::Protocol("unexpected EOF waiting for replay frame".into()))?;
    match resp {
        RpcResponse::Deltas { events } => Ok((stream, events)),
        RpcResponse::Error(err) => Err(ClientError::Rpc(err)),
        other => Err(ClientError::UnexpectedResponse(format!(
            "expected Deltas replay frame, got {other:?}"
        ))),
    }
}

async fn rpc_roundtrip(socket_path: &Path, cmd: &RpcCommand) -> Result<RpcResponse, ClientError> {
    let mut stream = UnixStream::connect(socket_path).await?;
    write_command_frame(&mut stream, cmd).await?;
    read_response_frame(&mut stream)
        .await?
        .ok_or_else(|| ClientError::Protocol("unexpected EOF waiting for RPC response".into()))
}

async fn write_command_frame(stream: &mut UnixStream, cmd: &RpcCommand) -> Result<(), ClientError> {
    let bytes = postcard::to_allocvec(cmd).map_err(|err| ClientError::Protocol(err.to_string()))?;
    write_frame_bytes(stream, &bytes).await
}

async fn read_response_frame(stream: &mut UnixStream) -> Result<Option<RpcResponse>, ClientError> {
    let Some(bytes) = read_frame_bytes(stream).await? else {
        return Ok(None);
    };
    let value =
        postcard::from_bytes(&bytes).map_err(|err| ClientError::Protocol(err.to_string()))?;
    Ok(Some(value))
}

async fn read_event_frame(stream: &mut UnixStream) -> Result<Option<TimelineEvent>, ClientError> {
    let Some(bytes) = read_frame_bytes(stream).await? else {
        return Ok(None);
    };
    let value =
        postcard::from_bytes(&bytes).map_err(|err| ClientError::Protocol(err.to_string()))?;
    Ok(Some(value))
}

pub(crate) async fn write_frame_bytes(
    stream: &mut UnixStream,
    bytes: &[u8],
) -> Result<(), ClientError> {
    if bytes.is_empty() || bytes.len() > MAX_CLIENT_FRAME_BYTES {
        return Err(ClientError::Protocol(format!(
            "encoded frame size {} outside 1..={MAX_CLIENT_FRAME_BYTES}",
            bytes.len()
        )));
    }
    let len = u32::try_from(bytes.len())
        .map_err(|_| ClientError::Protocol("frame length overflow".into()))?;
    stream.write_all(&len.to_be_bytes()).await?;
    stream.write_all(bytes).await?;
    stream.flush().await?;
    Ok(())
}

pub(crate) async fn read_frame_bytes(stream: &mut UnixStream) -> Result<Option<Vec<u8>>, ClientError> {
    let mut len_buf = [0u8; 4];
    let mut filled = 0;
    while filled < 4 {
        let n = stream.read(&mut len_buf[filled..]).await?;
        if n == 0 {
            if filled == 0 {
                return Ok(None);
            }
            return Err(ClientError::Io(std::io::Error::from(
                ErrorKind::UnexpectedEof,
            )));
        }
        filled += n;
    }
    let len = u32::from_be_bytes(len_buf);
    if len == 0 || (len as usize) > MAX_CLIENT_FRAME_BYTES {
        return Err(ClientError::Protocol(format!(
            "frame size {len} outside 1..={MAX_CLIENT_FRAME_BYTES}"
        )));
    }
    let mut payload = vec![0u8; len as usize];
    stream.read_exact(&mut payload).await?;
    Ok(Some(payload))
}

fn validate_command_env(env: &EnvironmentId, cmd: &RpcCommand) -> Result<(), RpcError> {
    if env.as_str().trim().is_empty() {
        return Err(RpcError::InvalidRequest(
            "environment_id must not be empty".into(),
        ));
    }
    let target_env = match cmd {
        RpcCommand::SubscribeDeltas { .. } => {
            return Err(RpcError::InvalidRequest(
                "use subscribe_window for delta streams".into(),
            ));
        }
        RpcCommand::GetCatalog | RpcCommand::GetCatalogConditional { .. } => return Ok(()),
        RpcCommand::CreateThread { .. } => {
            let local = EnvironmentId::local();
            if *env != local {
                return Err(RpcError::InvalidRequest(format!(
                    "CreateThread targets local environment '{local}', not '{env}'"
                )));
            }
            return Ok(());
        }
        RpcCommand::GetHistoryPage { thread_ref, .. }
        | RpcCommand::GetHistoryPageConditional { thread_ref, .. }
        | RpcCommand::AppendPrompt { thread_ref, .. }
        | RpcCommand::ResolveGate { thread_ref, .. }
        | RpcCommand::SetPinned { thread_ref, .. }
        | RpcCommand::SnoozeThread { thread_ref, .. }
        | RpcCommand::SettleThread { thread_ref }
        | RpcCommand::GetDiffSnapshot { thread_ref }
        | RpcCommand::ExpandFilePatch { thread_ref, .. }
        | RpcCommand::SwitchThreadDriver { thread_ref, .. }
        | RpcCommand::StopThreadRun { thread_ref }
        | RpcCommand::CommitWorktree { thread_ref, .. }
        | RpcCommand::PushWorktree { thread_ref, .. }
        | RpcCommand::OpenWorktreePr { thread_ref, .. } => &thread_ref.environment_id,
        RpcCommand::DeliverWorkerMail { mail } => match mail {
            WorkerMail::WorkerDone { child, .. }
            | WorkerMail::WorkerFailed { child, .. }
            | WorkerMail::DecisionGateRequested { child, .. } => &child.environment_id,
        },
    };
    if target_env != env {
        return Err(RpcError::InvalidRequest(format!(
            "command targets environment '{target_env}', expected '{env}'"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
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
}
