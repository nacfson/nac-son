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

    fn notify_resync_required(&self) {
        self.fan_out(ClientStreamEvent::ResyncRequired);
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
        self.notify_resync_required();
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

    pub fn connect_retrying(socket_path: PathBuf) -> Arc<Self> {
        let shared = Arc::new(ClientShared::new(socket_path));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let handle = tokio::runtime::Handle::try_current().ok().map(|rt| {
            let task_shared = Arc::clone(&shared);
            rt.spawn(run_delta_supervisor(task_shared, None, shutdown_rx))
        });
        Arc::new(Self {
            shared,
            shutdown_tx,
            supervisor: Mutex::new(handle),
            _mock_server: None,
        })
    }

    pub fn disconnected(socket_path: PathBuf) -> Arc<Self> {
        Self::connect_retrying(socket_path)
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
                    let replay_was_empty = replay.is_empty();
                    for event in replay {
                        shared.apply_and_fan_out(event);
                    }
                    let was_connected = shared.connected.load(Ordering::Acquire);
                    shared.connected.store(true, Ordering::Release);
                    if !was_connected && replay_was_empty {
                        shared.notify_resync_required();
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
        | RpcCommand::StageDiffHunk { thread_ref, .. }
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
mod tests;
