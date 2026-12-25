mod http_routes;
mod unix_rpc;

use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fs::File;
use std::hash::Hash;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use arc_swap::ArcSwap;
use nacson_core::{CoreCommand, CoreError, PrebuiltPayload, StateStore};
use nacson_proto::{
    DriverKind, EnvironmentId, GlobalThreadRef, ProjectId, RpcCommand, RpcError, RpcResponse,
    RunId, SeqCursor, ShelfBucket, ThreadId, ThreadKind, ThreadSummary, TimelinePage,
};
use nacson_ssh::{
    EnvironmentCatalog, LoopbackHttpTransport, MAX_CACHED_HISTORY_PAGES, load_environments,
};
use rusqlite::{Connection, OpenFlags};
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

pub use unix_rpc::{DeltaStream, MAX_UNIX_FRAME_BYTES, UnixRpcClient};

const SHUTDOWN_WAIT_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonConfig {
    pub state_dir: PathBuf,
    pub socket_path: PathBuf,
    pub loopback_port: u16,
    pub environment_id: EnvironmentId,
}

#[derive(Debug, Error)]
pub enum DaemonError {
    #[error("refusing to bind non-loopback address: {0}")]
    NonLoopbackBind(IpAddr),
    #[error("invalid config: {0}")]
    InvalidConfig(String),
    #[error("unsafe socket path: {0}")]
    UnsafeSocketPath(String),
    #[error("socket already in use: {0}")]
    SocketInUse(PathBuf),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("core error: {0}")]
    Core(#[from] CoreError),
    #[error("snapshot error: {0}")]
    Snapshot(#[from] nacson_core::SnapshotError),
    #[error("ssh error: {0}")]
    Ssh(#[from] nacson_ssh::SshError),
    #[error("rpc error: {0}")]
    Rpc(#[from] RpcError),
    #[error("sync failed for environment {environment_id}: {reason}")]
    SyncFailed {
        environment_id: EnvironmentId,
        reason: String,
    },
    #[error("protocol error: {0}")]
    Protocol(String),
}

pub(crate) struct MergedCatalogSnapshot {
    pub(crate) summaries: Vec<ThreadSummary>,
    pub(crate) payload: Arc<PrebuiltPayload>,
}

struct BoundedCacheInner<K> {
    order: VecDeque<K>,
    limit: usize,
}

struct BoundedPayloadCache<K> {
    map: ArcSwap<HashMap<K, Arc<PrebuiltPayload>>>,
    write_state: Mutex<BoundedCacheInner<K>>,
}

impl<K: Clone + Eq + Hash> BoundedPayloadCache<K> {
    fn new(limit: usize) -> Self {
        Self {
            map: ArcSwap::from_pointee(HashMap::new()),
            write_state: Mutex::new(BoundedCacheInner {
                order: VecDeque::new(),
                limit: limit.max(1),
            }),
        }
    }

    fn get(&self, key: &K) -> Option<Arc<PrebuiltPayload>> {
        self.map.load().get(key).cloned()
    }

    fn insert(&self, key: K, payload: Arc<PrebuiltPayload>) {
        let mut inner = self.write_state.lock().unwrap_or_else(|e| e.into_inner());
        let mut next = (**self.map.load()).clone();
        if !next.contains_key(&key) {
            if next.len() >= inner.limit
                && let Some(evicted) = inner.order.pop_front()
            {
                next.remove(&evicted);
            }
            inner.order.push_back(key.clone());
        }
        next.insert(key, payload);
        self.map.store(Arc::new(next));
    }
}

pub(crate) enum HistoryLookup {
    Found(Arc<PrebuiltPayload>),
    NotFound,
    Ambiguous(Vec<EnvironmentId>),
}

impl BoundedPayloadCache<(GlobalThreadRef, Option<SeqCursor>)> {
    fn find_by_thread_and_cursor(
        &self,
        thread_id: &ThreadId,
        before_seq: Option<SeqCursor>,
    ) -> HistoryLookup {
        let map = self.map.load();
        let mut first: Option<(&EnvironmentId, &Arc<PrebuiltPayload>)> = None;
        let mut conflicts = BTreeSet::new();
        for ((thread_ref, cursor), payload) in map.iter() {
            if &thread_ref.thread_id == thread_id && *cursor == before_seq {
                match first {
                    None => first = Some((&thread_ref.environment_id, payload)),
                    Some((first_env, _)) if first_env == &thread_ref.environment_id => {}
                    Some((first_env, _)) => {
                        conflicts.insert(first_env.clone());
                        conflicts.insert(thread_ref.environment_id.clone());
                    }
                }
            }
        }
        if !conflicts.is_empty() {
            HistoryLookup::Ambiguous(conflicts.into_iter().collect())
        } else if let Some((_, payload)) = first {
            HistoryLookup::Found(Arc::clone(payload))
        } else {
            HistoryLookup::NotFound
        }
    }
}

pub(crate) struct DaemonState {
    pub(crate) env_id: EnvironmentId,
    pub(crate) store: Arc<StateStore>,
    pub(crate) catalog: Arc<EnvironmentCatalog>,
    peer_env_ids: RwLock<BTreeSet<EnvironmentId>>,
    worktree_paths: RwLock<HashMap<ThreadId, PathBuf>>,
    catalog_rebuild_lock: Mutex<()>,
    merged_catalog: ArcSwap<MergedCatalogSnapshot>,
    local_older_history: BoundedPayloadCache<(ThreadId, SeqCursor)>,
    remote_history: BoundedPayloadCache<(GlobalThreadRef, Option<SeqCursor>)>,
    pub(crate) shutdown_rx: watch::Receiver<bool>,
}

impl DaemonState {
    pub(crate) fn catalog_payload(&self) -> Arc<PrebuiltPayload> {
        Arc::clone(&self.merged_catalog.load().payload)
    }

    pub(crate) fn merged_catalog_snapshot(&self) -> Arc<MergedCatalogSnapshot> {
        self.merged_catalog.load_full()
    }

    pub(crate) fn history_payload(
        &self,
        thread_id: &ThreadId,
        env_id: Option<&EnvironmentId>,
        before_seq: Option<SeqCursor>,
    ) -> Result<HistoryLookup, CoreError> {
        if let Some(env_id) = env_id {
            if env_id == &self.env_id {
                return self.local_history_payload(thread_id, before_seq);
            }
            let key = (
                GlobalThreadRef::new(env_id.clone(), thread_id.clone()),
                before_seq,
            );
            return Ok(match self.remote_history.get(&key) {
                Some(payload) => HistoryLookup::Found(payload),
                None => HistoryLookup::NotFound,
            });
        }

        match self.local_history_payload(thread_id, before_seq)? {
            HistoryLookup::Found(payload) => Ok(HistoryLookup::Found(payload)),
            HistoryLookup::NotFound => Ok(self
                .remote_history
                .find_by_thread_and_cursor(thread_id, before_seq)),
            HistoryLookup::Ambiguous(envs) => Ok(HistoryLookup::Ambiguous(envs)),
        }
    }

    fn local_history_payload(
        &self,
        thread_id: &ThreadId,
        before_seq: Option<SeqCursor>,
    ) -> Result<HistoryLookup, CoreError> {
        if let Some(cursor) = before_seq
            && let Some(cached) = self.local_older_history.get(&(thread_id.clone(), cursor))
        {
            return Ok(HistoryLookup::Found(cached));
        }

        let cacheable = before_seq.is_some_and(|cursor| {
            self.local_thread_last_seq(thread_id)
                .is_some_and(|last_seq| is_immutable_history_cursor(cursor, last_seq))
        });

        match self.store.history_page_snapshot(thread_id, before_seq) {
            Ok(payload) => {
                if cacheable && let Some(cursor) = before_seq {
                    self.local_older_history
                        .insert((thread_id.clone(), cursor), Arc::clone(&payload));
                }
                Ok(HistoryLookup::Found(payload))
            }
            Err(CoreError::ThreadNotFound(_)) => Ok(HistoryLookup::NotFound),
            Err(err) => Err(err),
        }
    }

    fn local_thread_last_seq(&self, thread_id: &ThreadId) -> Option<SeqCursor> {
        self.store
            .summaries()
            .into_iter()
            .find(|s| &s.thread_ref.thread_id == thread_id)
            .map(|s| s.last_seq)
    }

    pub(crate) fn cache_remote_history_page(
        &self,
        page: &TimelinePage,
        before_seq: Option<SeqCursor>,
    ) -> Result<(), DaemonError> {
        let payload = PrebuiltPayload::build_with_etag(page, page.history_etag.clone())?;
        self.remote_history
            .insert((page.thread_ref.clone(), before_seq), payload);
        Ok(())
    }

    pub(crate) fn worktree_path(&self, thread_id: &ThreadId) -> Option<PathBuf> {
        self.worktree_paths
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(thread_id)
            .cloned()
    }

    pub(crate) fn apply_local_and_rebuild(
        &self,
        cmd: CoreCommand,
        new_worktree: Option<(ThreadId, PathBuf)>,
    ) -> Result<SeqCursor, RpcError> {
        let seq = self.store.apply(cmd).map_err(|err| match err {
            CoreError::ThreadNotFound(id) => RpcError::NotFound(id.0),
            CoreError::GateNotFound { thread_id, gate_id } => {
                RpcError::NotFound(format!("gate {gate_id} on thread {thread_id}"))
            }
            CoreError::ThreadAlreadyExists(id) => {
                RpcError::InvalidRequest(format!("thread already exists: {id}"))
            }
            CoreError::InvalidState(msg) => RpcError::InvalidRequest(msg),
            other => RpcError::Internal(other.to_string()),
        })?;
        if let Some((thread_id, path)) = new_worktree {
            self.worktree_paths
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .insert(thread_id, path);
        }
        self.rebuild_merged_catalog()
            .map_err(|err| RpcError::Internal(err.to_string()))?;
        Ok(seq)
    }

    pub(crate) fn rebuild_merged_catalog(&self) -> Result<(), DaemonError> {
        let _guard = self
            .catalog_rebuild_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut summaries = self.store.summaries();
        let remote = self.catalog.all_cached_summaries();
        summaries.extend(
            remote
                .into_iter()
                .filter(|s| s.thread_ref.environment_id != self.env_id),
        );
        summaries.sort_by(|a, b| {
            (
                bucket_rank(a.bucket),
                Reverse(a.last_seq),
                a.thread_ref.environment_id.as_str(),
                a.thread_ref.thread_id.as_str(),
            )
                .cmp(&(
                    bucket_rank(b.bucket),
                    Reverse(b.last_seq),
                    b.thread_ref.environment_id.as_str(),
                    b.thread_ref.thread_id.as_str(),
                ))
        });
        let payload = PrebuiltPayload::build(&summaries)?;
        self.merged_catalog
            .store(Arc::new(MergedCatalogSnapshot { summaries, payload }));
        Ok(())
    }
}

pub struct DaemonHandle {
    state_dir: PathBuf,
    socket_path: PathBuf,
    socket_inode: Option<(u64, u64)>,
    socket_cleaned: bool,
    loopback_port: u16,
    state: Arc<DaemonState>,
    shutdown_tx: watch::Sender<bool>,
    http_task: Option<JoinHandle<()>>,
    unix_task: Option<JoinHandle<()>>,
    _socket_lock: Option<File>,
}

impl DaemonHandle {
    pub async fn start(cfg: DaemonConfig) -> Result<Self, DaemonError> {
        Self::start_on_addr(cfg, IpAddr::V4(Ipv4Addr::LOCALHOST)).await
    }

    pub async fn start_on_addr(cfg: DaemonConfig, listen_ip: IpAddr) -> Result<Self, DaemonError> {
        if !listen_ip.is_loopback() {
            return Err(DaemonError::NonLoopbackBind(listen_ip));
        }

        unix_rpc::ensure_private_dir(&cfg.state_dir)?;
        let bound_socket = unix_rpc::bind_unix_socket(&cfg.socket_path)?;

        let db_path = cfg.state_dir.join("state.db");
        let store = StateStore::open(&db_path, cfg.environment_id.clone())?;
        let worktree_paths = load_worktree_paths(&db_path)?;

        let env_path = cfg.state_dir.join("environments.json");
        let existing_envs = load_environments(&env_path)?;
        let peer_env_ids: BTreeSet<EnvironmentId> = existing_envs
            .into_iter()
            .map(|e| e.environment_id)
            .filter(|id| id != &cfg.environment_id)
            .collect();
        let catalog = Arc::new(EnvironmentCatalog::new(env_path)?);

        let tcp_listener =
            TcpListener::bind(SocketAddr::new(listen_ip, cfg.loopback_port)).await?;
        let loopback_port = tcp_listener.local_addr()?.port();

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let initial_summaries = store.summaries();
        let initial_payload = PrebuiltPayload::build(&initial_summaries)?;
        let state = Arc::new(DaemonState {
            env_id: cfg.environment_id,
            store,
            catalog,
            peer_env_ids: RwLock::new(peer_env_ids),
            worktree_paths: RwLock::new(worktree_paths),
            catalog_rebuild_lock: Mutex::new(()),
            merged_catalog: ArcSwap::from_pointee(MergedCatalogSnapshot {
                summaries: initial_summaries,
                payload: initial_payload,
            }),
            local_older_history: BoundedPayloadCache::new(MAX_CACHED_HISTORY_PAGES),
            remote_history: BoundedPayloadCache::new(MAX_CACHED_HISTORY_PAGES),
            shutdown_rx: shutdown_rx.clone(),
        });
        state.rebuild_merged_catalog()?;

        let router = http_routes::build_router(Arc::clone(&state));
        let mut http_shutdown = shutdown_rx.clone();
        let http_task = tokio::spawn(async move {
            let _ = axum::serve(tcp_listener, router)
                .with_graceful_shutdown(async move {
                    while !*http_shutdown.borrow() {
                        if http_shutdown.changed().await.is_err() {
                            break;
                        }
                    }
                })
                .await;
        });

        let socket = bound_socket.into_disarmed_parts();
        let unix_state = Arc::clone(&state);
        let unix_task = tokio::spawn(unix_rpc::serve_unix_rpc(
            socket.listener,
            unix_state,
            shutdown_rx,
        ));

        Ok(Self {
            state_dir: cfg.state_dir,
            socket_path: socket.path,
            socket_inode: socket.inode,
            socket_cleaned: false,
            loopback_port,
            state,
            shutdown_tx,
            http_task: Some(http_task),
            unix_task: Some(unix_task),
            _socket_lock: Some(socket.lock_file),
        })
    }

    pub fn loopback_port(&self) -> u16 {
        self.loopback_port
    }

    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    pub fn environment_id(&self) -> &EnvironmentId {
        &self.state.env_id
    }

    pub fn issue_pair_token(&self) -> String {
        self.state.catalog.peer_links().issue_pairing_token()
    }

    pub async fn attach_loopback_peer(
        &self,
        env_id: impl Into<EnvironmentId>,
        port: u16,
        pair_token: impl AsRef<str>,
    ) -> Result<(), DaemonError> {
        let env_id = env_id.into();
        if env_id == self.state.env_id {
            return Err(DaemonError::InvalidConfig(format!(
                "cannot attach self environment as peer: {env_id}"
            )));
        }
        let transport = LoopbackHttpTransport::new(port);
        let resp = transport.post_pair(pair_token.as_ref()).await?;
        if resp.status != 200 {
            return Err(DaemonError::Rpc(RpcError::Unauthorized(format!(
                "pairing with peer {env_id} on port {port} returned HTTP {}",
                resp.status
            ))));
        }
        self.state.catalog.attach_loopback_peer(
            env_id.clone(),
            env_id.as_str().to_owned(),
            port,
            None,
        )?;
        self.state
            .peer_env_ids
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(env_id);
        self.state.rebuild_merged_catalog()?;
        Ok(())
    }

    pub fn set_peer_online(&self, env_id: &EnvironmentId, online: bool) {
        self.state.catalog.set_tunnel_online(env_id, online);
    }

    pub async fn create_test_thread(
        &self,
        thread_id: &str,
        branch: &str,
    ) -> Result<SeqCursor, DaemonError> {
        let tid = ThreadId::from(thread_id);
        let wt_path = self.state_dir.join("worktrees").join(thread_id);
        self.state
            .apply_local_and_rebuild(
                CoreCommand::CreateThread {
                    thread_id: tid.clone(),
                    title: branch.to_owned(),
                    kind: ThreadKind::WorktreeAgent {
                        project_id: ProjectId::from("default"),
                        branch: branch.to_owned(),
                        worktree_path: wt_path.clone(),
                        driver: DriverKind::ClaudeStreamJson {
                            binary: "claude".to_owned(),
                        },
                    },
                    provenance: None,
                    pinned: false,
                },
                Some((tid, wt_path)),
            )
            .map_err(DaemonError::Rpc)
    }

    pub fn set_test_active_run(
        &self,
        thread_id: &str,
        run_id: Option<&str>,
    ) -> Result<SeqCursor, DaemonError> {
        self.state
            .apply_local_and_rebuild(
                CoreCommand::SetActiveRun {
                    thread_id: ThreadId::from(thread_id),
                    run_id: run_id.map(RunId::from),
                },
                None,
            )
            .map_err(DaemonError::Rpc)
    }

    pub async fn sync_once(&self) -> Result<(), DaemonError> {
        let peers: Vec<EnvironmentId> = self
            .state
            .peer_env_ids
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect();

        let mut first_error = None;
        for env_id in peers {
            if !self.state.catalog.is_online(&env_id) {
                continue;
            }
            match self
                .state
                .catalog
                .dispatch_command(&env_id, RpcCommand::GetCatalog)
                .await
            {
                Ok(RpcResponse::Catalog { .. }) => {}
                Ok(other) => {
                    self.state.catalog.set_tunnel_online(&env_id, false);
                    first_error.get_or_insert(DaemonError::SyncFailed {
                        environment_id: env_id,
                        reason: format!("unexpected catalog response: {other:?}"),
                    });
                }
                Err(err) => {
                    self.state.catalog.set_tunnel_online(&env_id, false);
                    first_error.get_or_insert(DaemonError::SyncFailed {
                        environment_id: env_id,
                        reason: err.to_string(),
                    });
                }
            }
        }

        self.state.rebuild_merged_catalog()?;
        if let Some(err) = first_error {
            return Err(err);
        }
        Ok(())
    }

    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.http_task.take() {
            join_or_abort(task).await;
        }
        if let Some(task) = self.unix_task.take() {
            join_or_abort(task).await;
        }
        self.cleanup_socket();
    }

    fn cleanup_socket(&mut self) {
        if !self.socket_cleaned {
            self.socket_cleaned = true;
            unix_rpc::cleanup_owned_socket(&self.socket_path, self.socket_inode);
            let _ = self._socket_lock.take();
        }
    }
}

impl Drop for DaemonHandle {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.http_task.take() {
            task.abort();
        }
        if let Some(task) = self.unix_task.take() {
            task.abort();
        }
        self.cleanup_socket();
    }
}

async fn join_or_abort(mut task: JoinHandle<()>) {
    if tokio::time::timeout(SHUTDOWN_WAIT_TIMEOUT, &mut task)
        .await
        .is_err()
    {
        task.abort();
        let _ = task.await;
    }
}

fn load_worktree_paths(db_path: &Path) -> Result<HashMap<ThreadId, PathBuf>, DaemonError> {
    let conn = Connection::open_with_flags(db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(CoreError::from)?;
    let mut stmt = conn
        .prepare("SELECT thread_id, kind_json FROM threads")
        .map_err(CoreError::from)?;
    let rows = stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(CoreError::from)?;
    let mut out = HashMap::new();
    for row in rows {
        let (thread_id, kind_json) = row.map_err(CoreError::from)?;
        if let Ok(ThreadKind::WorktreeAgent { worktree_path, .. }) =
            serde_json::from_str::<ThreadKind>(&kind_json)
        {
            out.insert(ThreadId::from(thread_id), worktree_path);
        }
    }
    Ok(out)
}

fn is_immutable_history_cursor(cursor: SeqCursor, last_seq: SeqCursor) -> bool {
    cursor.0 <= last_seq.0
}

fn bucket_rank(bucket: ShelfBucket) -> u8 {
    match bucket {
        ShelfBucket::ActiveNeedsAttention => 0,
        ShelfBucket::Pinned => 1,
        ShelfBucket::Working => 2,
        ShelfBucket::Snoozed => 3,
        ShelfBucket::Settled => 4,
    }
}
