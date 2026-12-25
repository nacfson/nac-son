use std::collections::{HashMap, VecDeque};
use std::fs::{self, File};
use std::io::Read;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use nacson_proto::{
    EnvironmentId, Etag, GlobalThreadRef, NodeId, RpcCommand, RpcError, RpcResponse, SeqCursor,
    ThreadSummary, TimelinePage,
};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::bootstrap::write_file_atomic_mode;
use crate::SshError;

pub const LOOPBACK_PROBE_TIMEOUT: Duration = Duration::from_secs(3);
pub const REMOTE_PROBE_TIMEOUT: Duration = Duration::from_secs(10);
pub const LIST_PROBE_TIMEOUT: Duration = Duration::from_secs(3);
pub const DEFAULT_PAIRING_TOKEN_TTL: Duration = Duration::from_secs(300);
pub const MAX_PENDING_PAIRING_TOKENS: usize = 64;
pub const MAX_CACHED_HISTORY_PAGES: usize = 256;
const MAX_LOOPBACK_HTTP_HEADER_BYTES: usize = 64 * 1024;
const MAX_LOOPBACK_HTTP_BODY_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnvironmentEntry {
    pub environment_id: EnvironmentId,
    pub label: String,
    pub ssh_alias: Option<String>,
    pub loopback_port: Option<u16>,
    pub node_id: Option<NodeId>,
    #[serde(skip)]
    pub online: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoopbackHttpResponse {
    pub status: u16,
    pub etag: Option<Etag>,
    pub body: Vec<u8>,
}

#[async_trait]
pub trait RemoteTransport: Send + Sync {
    async fn send(&self, env_id: &EnvironmentId, cmd: RpcCommand) -> Result<RpcResponse, RpcError>;
}

pub struct LoopbackHttpTransport {
    port: u16,
    timeout: Duration,
}

impl LoopbackHttpTransport {
    pub fn new(port: u16) -> Self {
        Self {
            port,
            timeout: LOOPBACK_PROBE_TIMEOUT,
        }
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub async fn fetch_catalog(
        &self,
        if_none_match: Option<&str>,
    ) -> Result<LoopbackHttpResponse, SshError> {
        let mut headers = Vec::new();
        if let Some(etag) = if_none_match {
            headers.push(("If-None-Match", etag));
        }
        loopback_http_request(self.port, "GET", "/api/catalog", &headers, None, self.timeout).await
    }

    pub async fn fetch_history(
        &self,
        thread_id: &str,
        before_seq: Option<SeqCursor>,
        if_none_match: Option<&str>,
    ) -> Result<LoopbackHttpResponse, SshError> {
        validate_path_segment(thread_id)?;
        let path = match before_seq {
            Some(seq) => format!("/api/threads/{thread_id}/history?before_seq={seq}"),
            None => format!("/api/threads/{thread_id}/history"),
        };
        let mut headers = Vec::new();
        if let Some(etag) = if_none_match {
            headers.push(("If-None-Match", etag));
        }
        loopback_http_request(self.port, "GET", &path, &headers, None, self.timeout).await
    }

    pub async fn post_pair(&self, token: &str) -> Result<LoopbackHttpResponse, SshError> {
        let body = serde_json::to_vec(&serde_json::json!({ "token": token }))?;
        loopback_http_request(
            self.port,
            "POST",
            "/api/pair",
            &[("Content-Type", "application/json")],
            Some(&body),
            self.timeout,
        )
        .await
    }
}

fn map_transport_err(env_id: &EnvironmentId, err: SshError) -> RpcError {
    match err {
        SshError::InvalidConfig(msg) => RpcError::InvalidRequest(msg),
        _ => RpcError::EnvironmentOffline {
            environment_id: env_id.clone(),
        },
    }
}

impl LoopbackHttpTransport {
    async fn send_catalog(
        &self,
        env_id: &EnvironmentId,
        if_none_match: Option<&Etag>,
    ) -> Result<RpcResponse, RpcError> {
        let resp = self
            .fetch_catalog(if_none_match.map(Etag::as_str))
            .await
            .map_err(|err| map_transport_err(env_id, err))?;
        if resp.status == 304 {
            let etag = resp
                .etag
                .or_else(|| if_none_match.cloned())
                .ok_or_else(|| {
                    RpcError::Transport("catalog fetch returned HTTP 304 without ETag".into())
                })?;
            return Ok(RpcResponse::NotModified { etag });
        }
        if resp.status != 200 {
            return Err(RpcError::Transport(format!(
                "catalog fetch returned HTTP {}",
                resp.status
            )));
        }
        let summaries: Vec<ThreadSummary> =
            if let Ok(parsed) = serde_json::from_slice::<RpcResponse>(&resp.body) {
                return Ok(parsed);
            } else {
                serde_json::from_slice(&resp.body)
                    .map_err(|err| RpcError::Transport(err.to_string()))?
            };
        let etag = resp
            .etag
            .unwrap_or_else(|| PeerLinkRegistry::linked_snapshot_hash(&summaries));
        Ok(RpcResponse::Catalog { summaries, etag })
    }

    async fn send_history_page(
        &self,
        env_id: &EnvironmentId,
        thread_ref: GlobalThreadRef,
        before_seq: Option<SeqCursor>,
        if_none_match: Option<&Etag>,
    ) -> Result<RpcResponse, RpcError> {
        let resp = self
            .fetch_history(
                thread_ref.thread_id.as_str(),
                before_seq,
                if_none_match.map(Etag::as_str),
            )
            .await
            .map_err(|err| map_transport_err(env_id, err))?;
        if resp.status == 304 {
            let etag = resp
                .etag
                .or_else(|| if_none_match.cloned())
                .ok_or_else(|| {
                    RpcError::Transport("history fetch returned HTTP 304 without ETag".into())
                })?;
            return Ok(RpcResponse::NotModified { etag });
        }
        if resp.status != 200 {
            return Err(RpcError::Transport(format!(
                "history fetch returned HTTP {}",
                resp.status
            )));
        }
        let page: TimelinePage = serde_json::from_slice(&resp.body)
            .map_err(|err| RpcError::Transport(err.to_string()))?;
        Ok(RpcResponse::HistoryPage(page))
    }
}

#[async_trait]
impl RemoteTransport for LoopbackHttpTransport {
    async fn send(
        &self,
        env_id: &EnvironmentId,
        cmd: RpcCommand,
    ) -> Result<RpcResponse, RpcError> {
        match cmd {
            RpcCommand::GetCatalog => self.send_catalog(env_id, None).await,
            RpcCommand::GetCatalogConditional { if_none_match } => {
                self.send_catalog(env_id, if_none_match.as_ref()).await
            }
            RpcCommand::GetHistoryPage {
                thread_ref,
                before_seq,
            } => {
                self.send_history_page(env_id, thread_ref, before_seq, None)
                    .await
            }
            RpcCommand::GetHistoryPageConditional {
                thread_ref,
                before_seq,
                if_none_match,
            } => {
                self.send_history_page(env_id, thread_ref, before_seq, if_none_match.as_ref())
                    .await
            }
            _ => Err(RpcError::Transport(
                "command requires a full RPC transport beyond loopback HTTP reads".into(),
            )),
        }
    }
}

struct PeerLinkState {
    pending_tokens: HashMap<String, Instant>,
    paired_peers: HashMap<NodeId, Instant>,
}

pub struct PeerLinkRegistry {
    token_ttl: Duration,
    state: Mutex<PeerLinkState>,
}

impl PeerLinkRegistry {
    pub fn new() -> Self {
        Self::with_ttl(DEFAULT_PAIRING_TOKEN_TTL)
    }

    pub fn with_ttl(token_ttl: Duration) -> Self {
        Self {
            token_ttl,
            state: Mutex::new(PeerLinkState {
                pending_tokens: HashMap::new(),
                paired_peers: HashMap::new(),
            }),
        }
    }

    pub fn issue_pairing_token(&self) -> String {
        self.try_issue_pairing_token()
            .expect("OS CSPRNG /dev/urandom unavailable")
    }

    pub fn try_issue_pairing_token(&self) -> Result<String, SshError> {
        let mut bytes = [0u8; 32];
        let mut rng = File::open("/dev/urandom")?;
        rng.read_exact(&mut bytes)?;
        let token = hex_encode(&bytes);

        let now = Instant::now();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.pending_tokens.retain(|_, exp| *exp > now);
        if state.pending_tokens.len() >= MAX_PENDING_PAIRING_TOKENS
            && let Some(oldest_key) = state
                .pending_tokens
                .iter()
                .min_by_key(|(_, exp)| **exp)
                .map(|(k, _)| k.clone())
        {
            state.pending_tokens.remove(&oldest_key);
        }
        state
            .pending_tokens
            .insert(token.clone(), now + self.token_ttl);
        Ok(token)
    }

    pub fn redeem_pairing_token(&self, token: &str, peer: NodeId) -> Result<(), SshError> {
        if token.len() != 64 || !token.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(SshError::InvalidPairingToken);
        }
        let candidate = token.to_ascii_lowercase();
        let now = Instant::now();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());

        let mut matched_key: Option<(String, Instant)> = None;
        for (stored, exp) in &state.pending_tokens {
            if constant_time_eq(stored.as_bytes(), candidate.as_bytes()) {
                matched_key = Some((stored.clone(), *exp));
            }
        }
        let Some((key, expires_at)) = matched_key else {
            return Err(SshError::InvalidPairingToken);
        };
        state.pending_tokens.remove(&key);
        if now > expires_at {
            return Err(SshError::PairingTokenExpired);
        }
        state.paired_peers.insert(peer, now);
        Ok(())
    }

    pub fn is_paired(&self, peer: &NodeId) -> bool {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.paired_peers.contains_key(peer)
    }

    pub fn probe_timeout_for_host(host: &str) -> Duration {
        let trimmed = host.trim();
        let normalized = if let Some(rest) = trimmed.strip_prefix('[') {
            rest.split_once(']').map(|(inner, _)| inner).unwrap_or(rest)
        } else if trimmed.parse::<IpAddr>().is_ok() {
            trimmed
        } else if let Some((h, port)) = trimmed.rsplit_once(':')
            && !h.contains(':')
            && port.chars().all(|c| c.is_ascii_digit())
        {
            h
        } else {
            trimmed
        };

        if normalized.eq_ignore_ascii_case("localhost") {
            return LOOPBACK_PROBE_TIMEOUT;
        }
        if let Ok(ip) = normalized.parse::<IpAddr>() {
            let is_loopback = match ip {
                IpAddr::V4(v4) => v4.is_loopback(),
                IpAddr::V6(v6) => {
                    v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
                }
            };
            if is_loopback {
                return LOOPBACK_PROBE_TIMEOUT;
            }
        }
        REMOTE_PROBE_TIMEOUT
    }

    pub fn linked_snapshot_hash(summaries: &[ThreadSummary]) -> Etag {
        let mut ordered: Vec<&ThreadSummary> = summaries.iter().collect();
        ordered.sort_by(|a, b| {
            (&a.thread_ref.environment_id, &a.thread_ref.thread_id, a.last_seq).cmp(&(
                &b.thread_ref.environment_id,
                &b.thread_ref.thread_id,
                b.last_seq,
            ))
        });

        let mut hasher = blake3::Hasher::new();
        hasher.update(&(ordered.len() as u64).to_le_bytes());
        for summary in ordered {
            let encoded = postcard::to_allocvec(summary).unwrap_or_default();
            hasher.update(&(encoded.len() as u64).to_le_bytes());
            hasher.update(&encoded);
        }
        Etag::from_hash_hex(&hasher.finalize().to_hex())
    }
}

impl Default for PeerLinkRegistry {
    fn default() -> Self {
        Self::new()
    }
}

pub fn save_environments(path: &Path, entries: &[EnvironmentEntry]) -> Result<(), SshError> {
    let bytes = serde_json::to_vec_pretty(entries)?;
    write_file_atomic_mode(path, &bytes, 0o600)
}

pub fn load_environments(path: &Path) -> Result<Vec<EnvironmentEntry>, SshError> {
    match fs::read(path) {
        Ok(bytes) => Ok(serde_json::from_slice(&bytes)?),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(err) => Err(err.into()),
    }
}

struct CatalogInner {
    entries: HashMap<EnvironmentId, EnvironmentEntry>,
    cached_summaries: HashMap<EnvironmentId, Vec<ThreadSummary>>,
    cached_history: HashMap<(GlobalThreadRef, Option<SeqCursor>), TimelinePage>,
    history_order: VecDeque<(GlobalThreadRef, Option<SeqCursor>)>,
    transports: HashMap<EnvironmentId, Arc<dyn RemoteTransport>>,
}

pub struct EnvironmentCatalog {
    config_path: Option<PathBuf>,
    peer_links: Arc<PeerLinkRegistry>,
    inner: RwLock<CatalogInner>,
}

impl EnvironmentCatalog {
    pub fn new(config_path: PathBuf) -> Result<Self, SshError> {
        let loaded = load_environments(&config_path)?;
        let entries = loaded
            .into_iter()
            .map(|e| (e.environment_id.clone(), e))
            .collect();
        Ok(Self {
            config_path: Some(config_path),
            peer_links: Arc::new(PeerLinkRegistry::new()),
            inner: RwLock::new(CatalogInner {
                entries,
                cached_summaries: HashMap::new(),
                cached_history: HashMap::new(),
                history_order: VecDeque::new(),
                transports: HashMap::new(),
            }),
        })
    }

    pub fn new_for_test() -> Self {
        Self {
            config_path: None,
            peer_links: Arc::new(PeerLinkRegistry::new()),
            inner: RwLock::new(CatalogInner {
                entries: HashMap::new(),
                cached_summaries: HashMap::new(),
                cached_history: HashMap::new(),
                history_order: VecDeque::new(),
                transports: HashMap::new(),
            }),
        }
    }

    pub fn peer_links(&self) -> Arc<PeerLinkRegistry> {
        Arc::clone(&self.peer_links)
    }

    pub fn upsert_environment(&self, entry: EnvironmentEntry) -> Result<(), SshError> {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if let Some(path) = &self.config_path {
            let mut snapshot: Vec<EnvironmentEntry> = inner
                .entries
                .iter()
                .filter(|(k, _)| *k != &entry.environment_id)
                .map(|(_, v)| v.clone())
                .collect();
            snapshot.push(entry.clone());
            save_environments(path, &snapshot)?;
        }
        inner.entries.insert(entry.environment_id.clone(), entry);
        Ok(())
    }

    pub fn save(&self) -> Result<(), SshError> {
        let Some(path) = &self.config_path else {
            return Ok(());
        };
        let inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let snapshot = inner.entries.values().cloned().collect::<Vec<_>>();
        save_environments(path, &snapshot)
    }

    pub fn attach_transport(&self, env_id: EnvironmentId, transport: Arc<dyn RemoteTransport>) {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        inner.transports.insert(env_id, transport);
    }

    pub fn attach_loopback_peer(
        &self,
        env_id: EnvironmentId,
        label: String,
        loopback_port: u16,
        node_id: Option<NodeId>,
    ) -> Result<(), SshError> {
        self.upsert_environment(EnvironmentEntry {
            environment_id: env_id.clone(),
            label,
            ssh_alias: None,
            loopback_port: Some(loopback_port),
            node_id,
            online: true,
        })?;
        self.attach_transport(env_id, Arc::new(LoopbackHttpTransport::new(loopback_port)));
        Ok(())
    }

    pub fn seed_cached_summaries(&self, env_id: EnvironmentId, summaries: Vec<ThreadSummary>) {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        inner.cached_summaries.insert(env_id, summaries);
    }

    pub fn cache_history_page(&self, page: TimelinePage, before_seq: Option<SeqCursor>) {
        let key = (page.thread_ref.clone(), before_seq);
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if !inner.cached_history.contains_key(&key) {
            if inner.cached_history.len() >= MAX_CACHED_HISTORY_PAGES
                && let Some(evicted) = inner.history_order.pop_front()
            {
                inner.cached_history.remove(&evicted);
            }
            inner.history_order.push_back(key.clone());
        }
        inner.cached_history.insert(key, page);
    }

    pub fn cached_history_page(
        &self,
        thread_ref: &GlobalThreadRef,
        before_seq: Option<SeqCursor>,
    ) -> Option<TimelinePage> {
        let inner = self.inner.read().unwrap_or_else(|e| e.into_inner());
        inner
            .cached_history
            .get(&(thread_ref.clone(), before_seq))
            .cloned()
    }

    pub fn set_tunnel_online(&self, env_id: &EnvironmentId, online: bool) {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        inner
            .entries
            .entry(env_id.clone())
            .and_modify(|entry| entry.online = online)
            .or_insert_with(|| EnvironmentEntry {
                environment_id: env_id.clone(),
                label: env_id.as_str().to_owned(),
                ssh_alias: None,
                loopback_port: None,
                node_id: None,
                online,
            });
    }

    pub fn is_online(&self, env_id: &EnvironmentId) -> bool {
        let inner = self.inner.read().unwrap_or_else(|e| e.into_inner());
        inner.entries.get(env_id).is_some_and(|e| e.online)
    }

    pub fn cached_summaries(&self, env_id: &EnvironmentId) -> Vec<ThreadSummary> {
        let inner = self.inner.read().unwrap_or_else(|e| e.into_inner());
        inner
            .cached_summaries
            .get(env_id)
            .cloned()
            .unwrap_or_default()
    }

    pub fn all_cached_summaries(&self) -> Vec<ThreadSummary> {
        let inner = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let mut all = Vec::new();
        for summaries in inner.cached_summaries.values() {
            all.extend(summaries.iter().cloned());
        }
        all
    }

    pub async fn dispatch_command(
        &self,
        env_id: &EnvironmentId,
        cmd: RpcCommand,
    ) -> Result<RpcResponse, RpcError> {
        let (online, transport) = {
            let inner = self.inner.read().unwrap_or_else(|e| e.into_inner());
            let online = inner.entries.get(env_id).is_some_and(|e| e.online);
            let transport = inner.transports.get(env_id).cloned();
            (online, transport)
        };

        if !online {
            if cmd.is_mutating() {
                return Err(RpcError::EnvironmentOffline {
                    environment_id: env_id.clone(),
                });
            }
            return match cmd {
                RpcCommand::GetCatalog => {
                    let summaries = self.cached_summaries(env_id);
                    let etag = PeerLinkRegistry::linked_snapshot_hash(&summaries);
                    Ok(RpcResponse::Catalog { summaries, etag })
                }
                RpcCommand::GetCatalogConditional { if_none_match } => {
                    let summaries = self.cached_summaries(env_id);
                    let etag = PeerLinkRegistry::linked_snapshot_hash(&summaries);
                    if if_none_match.as_ref() == Some(&etag) {
                        Ok(RpcResponse::NotModified { etag })
                    } else {
                        Ok(RpcResponse::Catalog { summaries, etag })
                    }
                }
                RpcCommand::GetHistoryPage {
                    thread_ref,
                    before_seq,
                } => self
                    .cached_history_page(&thread_ref, before_seq)
                    .map(RpcResponse::HistoryPage)
                    .ok_or_else(|| RpcError::EnvironmentOffline {
                        environment_id: env_id.clone(),
                    }),
                RpcCommand::GetHistoryPageConditional {
                    thread_ref,
                    before_seq,
                    if_none_match,
                } => match self.cached_history_page(&thread_ref, before_seq) {
                    Some(page) if if_none_match.as_ref() == Some(&page.history_etag) => {
                        Ok(RpcResponse::NotModified {
                            etag: page.history_etag,
                        })
                    }
                    Some(page) => Ok(RpcResponse::HistoryPage(page)),
                    None => Err(RpcError::EnvironmentOffline {
                        environment_id: env_id.clone(),
                    }),
                },
                RpcCommand::SubscribeDeltas { .. }
                | RpcCommand::GetDiffSnapshot { .. }
                | RpcCommand::ExpandFilePatch { .. } => Err(RpcError::EnvironmentOffline {
                    environment_id: env_id.clone(),
                }),
                _ => unreachable!("mutating commands returned above"),
            };
        }

        let Some(transport) = transport else {
            return Err(RpcError::Transport(format!(
                "no transport attached for environment {env_id}"
            )));
        };

        let is_get_catalog = matches!(
            &cmd,
            RpcCommand::GetCatalog | RpcCommand::GetCatalogConditional { .. }
        );
        let requested_history = match &cmd {
            RpcCommand::GetHistoryPage {
                thread_ref,
                before_seq,
            }
            | RpcCommand::GetHistoryPageConditional {
                thread_ref,
                before_seq,
                ..
            } => Some((thread_ref.clone(), *before_seq)),
            _ => None,
        };
        let sent_if_none_match = match &cmd {
            RpcCommand::GetCatalogConditional { if_none_match }
            | RpcCommand::GetHistoryPageConditional { if_none_match, .. } => {
                if_none_match.is_some()
            }
            _ => false,
        };
        let resp = transport.send(env_id, cmd).await?;
        match &resp {
            RpcResponse::NotModified { .. } if !sent_if_none_match => {
                return Err(RpcError::Transport(format!(
                    "unexpected NotModified response for environment {env_id} without If-None-Match"
                )));
            }
            RpcResponse::Catalog { summaries, .. } => {
                if let Some(bad) = summaries
                    .iter()
                    .find(|s| s.thread_ref.environment_id != *env_id)
                {
                    return Err(RpcError::Transport(format!(
                        "catalog response for environment {env_id} contained summary for {}",
                        bad.thread_ref.environment_id
                    )));
                }
                if is_get_catalog {
                    self.seed_cached_summaries(env_id.clone(), summaries.clone());
                }
            }
            RpcResponse::HistoryPage(page) => {
                if let Some((requested_ref, before_seq)) = requested_history {
                    if page.thread_ref != requested_ref
                        || page.thread_ref.environment_id != *env_id
                    {
                        return Err(RpcError::Transport(format!(
                            "history page mismatch for environment {env_id}: expected {requested_ref:?}, got {:?}",
                            page.thread_ref
                        )));
                    }
                    self.cache_history_page(page.clone(), before_seq);
                }
            }
            _ => {}
        }
        Ok(resp)
    }
}

struct ParsedHttpHeaders {
    status: u16,
    etag: Option<Etag>,
    content_length: Option<usize>,
    is_chunked: bool,
}

struct BufferedHttpStream {
    stream: TcpStream,
    buf: Vec<u8>,
    pos: usize,
}

impl BufferedHttpStream {
    fn new(stream: TcpStream, leftover: Vec<u8>) -> Self {
        Self {
            stream,
            buf: leftover,
            pos: 0,
        }
    }

    fn buffered(&self) -> &[u8] {
        &self.buf[self.pos..]
    }

    fn compact(&mut self) {
        if self.pos > 0 {
            self.buf.drain(..self.pos);
            self.pos = 0;
        }
    }

    async fn read_more(&mut self) -> Result<usize, std::io::Error> {
        self.compact();
        let mut chunk = [0u8; 4096];
        let n = self.stream.read(&mut chunk).await?;
        if n > 0 {
            self.buf.extend_from_slice(&chunk[..n]);
        }
        Ok(n)
    }

    async fn read_line_crlf(&mut self, port: u16, max_len: usize) -> Result<String, SshError> {
        loop {
            if let Some(rel) = self.buffered().iter().position(|&b| b == b'\n') {
                if rel == 0 || self.buffered()[rel - 1] != b'\r' {
                    return Err(SshError::ProbeFailed {
                        port,
                        reason: "malformed CRLF in HTTP chunked body".into(),
                    });
                }
                let line_len = rel - 1;
                if line_len > max_len {
                    return Err(SshError::ProbeFailed {
                        port,
                        reason: "HTTP chunked line exceeded size cap".into(),
                    });
                }
                let line = std::str::from_utf8(&self.buffered()[..line_len])
                    .map_err(|_| SshError::ProbeFailed {
                        port,
                        reason: "non-utf8 HTTP chunked line".into(),
                    })?
                    .to_owned();
                self.pos += rel + 1;
                return Ok(line);
            }
            if self.buffered().len() > max_len + 2 {
                return Err(SshError::ProbeFailed {
                    port,
                    reason: "HTTP chunked line exceeded size cap".into(),
                });
            }
            if self.read_more().await? == 0 {
                return Err(SshError::ProbeFailed {
                    port,
                    reason: "unexpected EOF in HTTP chunked body".into(),
                });
            }
        }
    }

    async fn read_exact_into(
        &mut self,
        port: u16,
        target: &mut Vec<u8>,
        expected: usize,
    ) -> Result<(), SshError> {
        let mut remaining = expected;
        while remaining > 0 {
            if self.buffered().is_empty() && self.read_more().await? == 0 {
                return Err(SshError::ProbeFailed {
                    port,
                    reason: format!(
                        "truncated HTTP body: expected {expected} more bytes, got {}",
                        expected - remaining
                    ),
                });
            }
            let take = remaining.min(self.buffered().len());
            target.extend_from_slice(&self.buffered()[..take]);
            self.pos += take;
            remaining -= take;
        }
        Ok(())
    }

    async fn read_exact_bytes(&mut self, port: u16, len: usize) -> Result<Vec<u8>, SshError> {
        let mut out = Vec::with_capacity(len.min(64 * 1024));
        self.read_exact_into(port, &mut out, len).await?;
        Ok(out)
    }

    async fn read_to_eof_bounded(&mut self, port: u16) -> Result<Vec<u8>, SshError> {
        if self.buffered().len() > MAX_LOOPBACK_HTTP_BODY_BYTES {
            return Err(SshError::ProbeFailed {
                port,
                reason: "loopback HTTP response exceeded size cap".into(),
            });
        }
        let mut body = self.buffered().to_vec();
        self.pos = self.buf.len();
        let mut chunk = [0u8; 4096];
        loop {
            let n = self.stream.read(&mut chunk).await?;
            if n == 0 {
                return Ok(body);
            }
            if body.len().saturating_add(n) > MAX_LOOPBACK_HTTP_BODY_BYTES {
                return Err(SshError::ProbeFailed {
                    port,
                    reason: "loopback HTTP response exceeded size cap".into(),
                });
            }
            body.extend_from_slice(&chunk[..n]);
        }
    }
}

fn is_http_token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

fn validate_http_header(name: &str, value: &str) -> Result<(), SshError> {
    if !is_http_token(name) {
        return Err(SshError::InvalidConfig(format!(
            "invalid HTTP header name: {name:?}"
        )));
    }
    if value
        .bytes()
        .any(|b| (b < 0x20 && b != b'\t') || b == 0x7f)
    {
        return Err(SshError::InvalidConfig(format!(
            "invalid control character in HTTP header {name}"
        )));
    }
    Ok(())
}

fn parse_response_headers(port: u16, head_bytes: &[u8]) -> Result<ParsedHttpHeaders, SshError> {
    let head = std::str::from_utf8(head_bytes).map_err(|_| SshError::ProbeFailed {
        port,
        reason: "non-utf8 HTTP response headers".into(),
    })?;
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or("");
    let mut status_parts = status_line.split_ascii_whitespace();
    let version = status_parts.next().unwrap_or("");
    let status = status_parts
        .next()
        .and_then(|s| s.parse::<u16>().ok())
        .filter(|&code| (version == "HTTP/1.1" || version == "HTTP/1.0") && (100..=599).contains(&code))
        .ok_or_else(|| SshError::ProbeFailed {
            port,
            reason: format!("invalid HTTP status line: {status_line:?}"),
        })?;

    let mut etag = None;
    let mut content_length: Option<usize> = None;
    let mut is_chunked = false;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let key = name.trim();
        let val = value.trim();
        if key.eq_ignore_ascii_case("etag") {
            etag = Some(Etag::from_hash_hex(val));
        } else if key.eq_ignore_ascii_case("content-length") {
            let parsed = if val.is_empty() || !val.bytes().all(|b| b.is_ascii_digit()) {
                return Err(SshError::ProbeFailed {
                    port,
                    reason: format!("invalid Content-Length header: {val:?}"),
                });
            } else {
                val.parse::<usize>().map_err(|_| SshError::ProbeFailed {
                    port,
                    reason: format!("Content-Length overflow: {val:?}"),
                })?
            };
            if parsed > MAX_LOOPBACK_HTTP_BODY_BYTES {
                return Err(SshError::ProbeFailed {
                    port,
                    reason: "loopback HTTP response exceeded size cap".into(),
                });
            }
            if let Some(prev) = content_length
                && prev != parsed
            {
                return Err(SshError::ProbeFailed {
                    port,
                    reason: format!("conflicting Content-Length headers: {prev} vs {parsed}"),
                });
            }
            content_length = Some(parsed);
        } else if key.eq_ignore_ascii_case("transfer-encoding")
            && val
                .split(',')
                .any(|part| part.trim().eq_ignore_ascii_case("chunked"))
        {
            is_chunked = true;
        }
    }

    Ok(ParsedHttpHeaders {
        status,
        etag,
        content_length,
        is_chunked,
    })
}

async fn read_chunked_body(reader: &mut BufferedHttpStream, port: u16) -> Result<Vec<u8>, SshError> {
    let mut body = Vec::new();
    loop {
        let size_line = reader
            .read_line_crlf(port, MAX_LOOPBACK_HTTP_HEADER_BYTES)
            .await?;
        let size_hex = size_line
            .split_once(';')
            .map(|(s, _)| s)
            .unwrap_or(&size_line)
            .trim();
        if size_hex.is_empty() || !size_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(SshError::ProbeFailed {
                port,
                reason: format!("invalid HTTP chunk size: {size_line:?}"),
            });
        }
        let chunk_size = usize::from_str_radix(size_hex, 16).map_err(|_| SshError::ProbeFailed {
            port,
            reason: format!("HTTP chunk size overflow: {size_hex:?}"),
        })?;
        if chunk_size == 0 {
            let mut trailer_bytes = 0usize;
            loop {
                let trailer = reader
                    .read_line_crlf(port, MAX_LOOPBACK_HTTP_HEADER_BYTES)
                    .await?;
                if trailer.is_empty() {
                    return Ok(body);
                }
                trailer_bytes = trailer_bytes.saturating_add(trailer.len() + 2);
                if trailer_bytes > MAX_LOOPBACK_HTTP_HEADER_BYTES {
                    return Err(SshError::ProbeFailed {
                        port,
                        reason: "HTTP chunk trailers exceeded size cap".into(),
                    });
                }
            }
        }
        let next_len = body.len().checked_add(chunk_size).ok_or_else(|| SshError::ProbeFailed {
            port,
            reason: "loopback HTTP response exceeded size cap".into(),
        })?;
        if next_len > MAX_LOOPBACK_HTTP_BODY_BYTES {
            return Err(SshError::ProbeFailed {
                port,
                reason: "loopback HTTP response exceeded size cap".into(),
            });
        }
        reader.read_exact_into(port, &mut body, chunk_size).await?;
        let crlf = reader.read_exact_bytes(port, 2).await?;
        if crlf != b"\r\n" {
            return Err(SshError::ProbeFailed {
                port,
                reason: "missing CRLF after HTTP chunk payload".into(),
            });
        }
    }
}

async fn loopback_http_request(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<&[u8]>,
    timeout: Duration,
) -> Result<LoopbackHttpResponse, SshError> {
    if !is_http_token(method) {
        return Err(SshError::InvalidConfig(format!(
            "invalid loopback HTTP method: {method:?}"
        )));
    }
    if !path.starts_with('/') || path.bytes().any(|b| b <= 0x20 || b == 0x7f) {
        return Err(SshError::InvalidConfig(format!(
            "invalid loopback HTTP path: {path}"
        )));
    }
    for (name, value) in headers {
        validate_http_header(name, value)?;
    }

    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    tokio::time::timeout(timeout, async {
        let mut stream = TcpStream::connect(addr).await.map_err(|err| SshError::ProbeFailed {
            port,
            reason: err.to_string(),
        })?;
        let mut req = format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n");
        for (name, value) in headers {
            req.push_str(name);
            req.push_str(": ");
            req.push_str(value);
            req.push_str("\r\n");
        }
        if let Some(payload) = body {
            req.push_str(&format!("Content-Length: {}\r\n", payload.len()));
        }
        req.push_str("Connection: close\r\n\r\n");
        stream.write_all(req.as_bytes()).await?;
        if let Some(payload) = body {
            stream.write_all(payload).await?;
        }

        let mut head_buf = Vec::with_capacity(1024);
        let mut chunk = [0u8; 4096];
        let split = loop {
            let prev_len = head_buf.len();
            let n = stream.read(&mut chunk).await?;
            if n == 0 {
                return Err(SshError::ProbeFailed {
                    port,
                    reason: "unexpected EOF before end of HTTP response headers".into(),
                });
            }
            head_buf.extend_from_slice(&chunk[..n]);
            let search_start = prev_len.saturating_sub(3);
            if let Some(rel) = head_buf[search_start..].windows(4).position(|w| w == b"\r\n\r\n") {
                let end = search_start + rel;
                if end > MAX_LOOPBACK_HTTP_HEADER_BYTES {
                    return Err(SshError::ProbeFailed {
                        port,
                        reason: "HTTP response headers exceeded size cap".into(),
                    });
                }
                break end;
            }
            if head_buf.len() > MAX_LOOPBACK_HTTP_HEADER_BYTES + 4 {
                return Err(SshError::ProbeFailed {
                    port,
                    reason: "HTTP response headers exceeded size cap".into(),
                });
            }
        };

        let parsed = parse_response_headers(port, &head_buf[..split])?;
        if parsed.status == 304 || parsed.status == 204 {
            return Ok(LoopbackHttpResponse {
                status: parsed.status,
                etag: parsed.etag,
                body: Vec::new(),
            });
        }

        let leftover = head_buf[split + 4..].to_vec();
        let mut reader = BufferedHttpStream::new(stream, leftover);
        let body_bytes = if parsed.is_chunked {
            read_chunked_body(&mut reader, port).await?
        } else if let Some(content_length) = parsed.content_length {
            reader.read_exact_bytes(port, content_length).await?
        } else {
            reader.read_to_eof_bounded(port).await?
        };
        Ok(LoopbackHttpResponse {
            status: parsed.status,
            etag: parsed.etag,
            body: body_bytes,
        })
    })
    .await
    .map_err(|_| SshError::ProbeFailed {
        port,
        reason: format!("loopback HTTP request timed out after {}ms", timeout.as_millis()),
    })?
}

fn validate_path_segment(segment: &str) -> Result<(), SshError> {
    if segment.is_empty()
        || segment == "."
        || segment == ".."
        || segment.contains(['/', '\\', '?', '#', '\r', '\n', ' ', '\0'])
    {
        return Err(SshError::InvalidConfig(format!(
            "invalid thread path segment: {segment}"
        )));
    }
    Ok(())
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use nacson_proto::{
        DriverKind, ShelfBucket, ThreadId, ThreadKind, ThreadKindTag, TriggerSource, WorkerMail,
    };
    use tokio::net::TcpListener;

    use super::*;

    fn sample_summary(env: &EnvironmentId) -> ThreadSummary {
        ThreadSummary::new_bounded(
            GlobalThreadRef::new(env.clone(), ThreadId::from("th-1")),
            "feat/ssh-tunnel".into(),
            ThreadKindTag::WorktreeAgent,
            None,
            ShelfBucket::Working,
            false,
            false,
            None,
            Some((10, 2)),
            Etag::from_hash_hex(&"a".repeat(64)),
            SeqCursor(5),
        )
    }

    fn sample_write_command(env: &EnvironmentId) -> RpcCommand {
        RpcCommand::AppendPrompt {
            thread_ref: GlobalThreadRef::new(env.clone(), ThreadId::from("th-1")),
            text: "hi".into(),
            trigger_source: TriggerSource::Operator,
        }
    }

    #[tokio::test]
    async fn offline_environment_serves_cached_summaries_and_fails_fast_on_writes() {
        let cat = EnvironmentCatalog::new_for_test();
        let zot = EnvironmentId::from("zotDebian");
        cat.seed_cached_summaries(zot.clone(), vec![sample_summary(&zot)]);
        cat.set_tunnel_online(&zot, false);

        assert_eq!(cat.cached_summaries(&zot).len(), 1);
        let catalog_resp = cat.dispatch_command(&zot, RpcCommand::GetCatalog).await.unwrap();
        assert!(matches!(catalog_resp, RpcResponse::Catalog { summaries, .. } if summaries.len() == 1));

        let t_ref = GlobalThreadRef::new(zot.clone(), ThreadId::from("th-1"));
        let writes = vec![
            RpcCommand::CreateThread {
                thread_id: ThreadId::from("th-2"),
                title: "x".into(),
                kind: ThreadKind::BotSession {
                    profile: "p".into(),
                    driver: DriverKind::ClaudeStreamJson { binary: "claude".into() },
                    tokens_used: 0,
                    handoff_at_tokens: 1000,
                },
                provenance: None,
                pinned: false,
            },
            sample_write_command(&zot),
            RpcCommand::ResolveGate {
                thread_ref: t_ref.clone(),
                gate_id: "g".into(),
                approved: true,
                answer: None,
            },
            RpcCommand::DeliverWorkerMail {
                mail: WorkerMail::WorkerFailed {
                    child: t_ref.clone(),
                    reason: "boom".into(),
                },
            },
            RpcCommand::SetPinned {
                thread_ref: t_ref.clone(),
                pinned: true,
            },
            RpcCommand::SnoozeThread {
                thread_ref: t_ref.clone(),
                snoozed: true,
            },
            RpcCommand::SettleThread { thread_ref: t_ref },
        ];
        for cmd in writes {
            let err = cat.dispatch_command(&zot, cmd).await.unwrap_err();
            assert_eq!(err, RpcError::EnvironmentOffline { environment_id: zot.clone() });
        }
    }

    #[tokio::test]
    async fn offline_environment_serves_cached_history_page_and_fails_fast_on_miss() {
        let cat = EnvironmentCatalog::new_for_test();
        let zot = EnvironmentId::from("zotDebian");
        let t_ref = GlobalThreadRef::new(zot.clone(), ThreadId::from("th-1"));
        let page = TimelinePage {
            thread_ref: t_ref.clone(),
            events: Vec::new(),
            next_before_seq: None,
            history_etag: Etag::from_hash_hex(&"c".repeat(64)),
        };
        cat.cache_history_page(page.clone(), None);
        cat.set_tunnel_online(&zot, false);

        let hit = cat
            .dispatch_command(
                &zot,
                RpcCommand::GetHistoryPage {
                    thread_ref: t_ref.clone(),
                    before_seq: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(hit, RpcResponse::HistoryPage(page));

        let miss = cat
            .dispatch_command(
                &zot,
                RpcCommand::GetHistoryPage {
                    thread_ref: t_ref,
                    before_seq: Some(SeqCursor(10)),
                },
            )
            .await
            .unwrap_err();
        assert_eq!(miss, RpcError::EnvironmentOffline { environment_id: zot });
    }

    #[test]
    fn environments_json_persists_with_0600_mode_inside_0700_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let config_dir = tmp.path().join("nacson");
        let path = config_dir.join("environments.json");
        let entries = vec![EnvironmentEntry {
            environment_id: EnvironmentId::from("zotDebian"),
            label: "Zot Debian".into(),
            ssh_alias: Some("zot".into()),
            loopback_port: Some(41000),
            node_id: Some(NodeId::from("node-zot")),
            online: false,
        }];
        save_environments(&path, &entries).unwrap();
        assert_eq!(load_environments(&path).unwrap(), entries);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let dir_mode = std::fs::metadata(&config_dir).unwrap().permissions().mode() & 0o777;
            let file_mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(dir_mode, 0o700);
            assert_eq!(file_mode, 0o600);
        }
    }

    #[test]
    fn peer_link_token_is_256_bit_hex_and_single_use() {
        let reg = PeerLinkRegistry::new();
        let token = reg.issue_pairing_token();
        assert_eq!(token.len(), 64);
        assert!(token.chars().all(|c| c.is_ascii_hexdigit()));
        assert!(reg.redeem_pairing_token(&token, NodeId::from("peer-1")).is_ok());
        assert!(reg.is_paired(&NodeId::from("peer-1")));
        assert!(matches!(
            reg.redeem_pairing_token(&token, NodeId::from("peer-2")),
            Err(SshError::InvalidPairingToken)
        ));
    }

    #[test]
    fn peer_link_probe_timeout_distinguishes_loopback_from_tailnet() {
        assert_eq!(PeerLinkRegistry::probe_timeout_for_host("127.0.0.1"), LOOPBACK_PROBE_TIMEOUT);
        assert_eq!(PeerLinkRegistry::probe_timeout_for_host("::1"), LOOPBACK_PROBE_TIMEOUT);
        assert_eq!(PeerLinkRegistry::probe_timeout_for_host("[::1]:3773"), LOOPBACK_PROBE_TIMEOUT);
        assert_eq!(PeerLinkRegistry::probe_timeout_for_host("localhost"), LOOPBACK_PROBE_TIMEOUT);
        assert_eq!(PeerLinkRegistry::probe_timeout_for_host("zot.tail1234.ts.net"), REMOTE_PROBE_TIMEOUT);
        assert_eq!(PeerLinkRegistry::probe_timeout_for_host("100.64.0.9"), REMOTE_PROBE_TIMEOUT);
    }

    #[test]
    fn linked_snapshot_hash_detects_divergent_windows_at_equal_seq_cursor() {
        let env = EnvironmentId::from("zotDebian");
        let a = sample_summary(&env);
        let mut b = a.clone();
        b.history_etag = Etag::from_hash_hex(&"b".repeat(64));
        assert_eq!(a.last_seq, b.last_seq);
        assert_ne!(
            PeerLinkRegistry::linked_snapshot_hash(&[a]),
            PeerLinkRegistry::linked_snapshot_hash(&[b])
        );
    }

    #[tokio::test]
    async fn online_loopback_http_peer_fetches_and_caches_catalog() {
        let env = EnvironmentId::from("zotDebian");
        let summary = sample_summary(&env);
        let body = serde_json::to_vec(&vec![summary.clone()]).unwrap();
        let etag = PeerLinkRegistry::linked_snapshot_hash(&[summary]);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut req_buf = [0u8; 512];
            let _ = stream.read(&mut req_buf).await.unwrap();
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nETag: {etag}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(&body).await.unwrap();
        });

        let cat = EnvironmentCatalog::new_for_test();
        cat.attach_loopback_peer(env.clone(), "Zot".into(), port, None).unwrap();
        let resp = cat.dispatch_command(&env, RpcCommand::GetCatalog).await.unwrap();
        assert!(matches!(resp, RpcResponse::Catalog { summaries, .. } if summaries.len() == 1));
        assert_eq!(cat.cached_summaries(&env).len(), 1);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn loopback_http_rejects_crlf_and_control_chars_in_headers() {
        let client = LoopbackHttpTransport::new(1);
        for bad in [
            "\"ok\"\r\nX-Injected: 1",
            "\"ok\"\nX-Injected: 1",
            "\"ok\"\rX-Injected: 1",
            "\"ok\"\0tail",
            "\"ok\"\x7ftail",
        ] {
            let cat_err = client.fetch_catalog(Some(bad)).await.unwrap_err();
            assert!(
                matches!(cat_err, SshError::InvalidConfig(_)),
                "expected InvalidConfig for catalog header {bad:?}, got {cat_err:?}"
            );
            let hist_err = client.fetch_history("th-1", None, Some(bad)).await.unwrap_err();
            assert!(
                matches!(hist_err, SshError::InvalidConfig(_)),
                "expected InvalidConfig for history header {bad:?}, got {hist_err:?}"
            );
        }

        let env = EnvironmentId::from("zotDebian");
        let err = client
            .send(
                &env,
                RpcCommand::GetHistoryPage {
                    thread_ref: GlobalThreadRef::new(env.clone(), ThreadId::from("../evil")),
                    before_seq: None,
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, RpcError::InvalidRequest(_)),
            "expected InvalidRequest for bad thread_id, got {err:?}"
        );
    }

    #[tokio::test]
    async fn reloaded_catalog_starts_offline_even_when_file_marks_online_true() {
        let tmp = tempfile::tempdir().unwrap();
        let config_path = tmp.path().join("environments.json");
        let env = EnvironmentId::from("zotDebian");

        let original = EnvironmentCatalog::new(config_path.clone()).unwrap();
        original
            .attach_loopback_peer(env.clone(), "Zot".into(), 41234, None)
            .unwrap();

        let reloaded_from_attach = EnvironmentCatalog::new(config_path.clone()).unwrap();
        assert!(!reloaded_from_attach.is_online(&env));
        reloaded_from_attach.seed_cached_summaries(env.clone(), vec![sample_summary(&env)]);
        let cached = reloaded_from_attach
            .dispatch_command(&env, RpcCommand::GetCatalog)
            .await
            .unwrap();
        assert!(matches!(cached, RpcResponse::Catalog { summaries, .. } if summaries.len() == 1));
        assert_eq!(
            reloaded_from_attach
                .dispatch_command(&env, sample_write_command(&env))
                .await
                .unwrap_err(),
            RpcError::EnvironmentOffline {
                environment_id: env.clone()
            }
        );

        let legacy_json = serde_json::json!([{
            "environment_id": "zotDebian",
            "label": "Zot",
            "ssh_alias": null,
            "loopback_port": 41234,
            "node_id": null,
            "online": true
        }]);
        std::fs::write(&config_path, serde_json::to_vec(&legacy_json).unwrap()).unwrap();
        let reloaded_legacy = EnvironmentCatalog::new(config_path).unwrap();
        assert!(!reloaded_legacy.is_online(&env));
        assert_eq!(
            reloaded_legacy
                .dispatch_command(&env, sample_write_command(&env))
                .await
                .unwrap_err(),
            RpcError::EnvironmentOffline {
                environment_id: env
            }
        );
    }

    #[test]
    fn upsert_environment_disk_failure_does_not_mutate_memory_and_concurrent_upserts_keep_all() {
        let tmp = tempfile::tempdir().unwrap();
        let dir_as_file = tmp.path().join("environments.json");
        std::fs::create_dir(&dir_as_file).unwrap();
        let failing_cat = EnvironmentCatalog {
            config_path: Some(dir_as_file),
            peer_links: Arc::new(PeerLinkRegistry::new()),
            inner: RwLock::new(CatalogInner {
                entries: HashMap::new(),
                cached_summaries: HashMap::new(),
                cached_history: HashMap::new(),
                history_order: VecDeque::new(),
                transports: HashMap::new(),
            }),
        };
        let failed_env = EnvironmentId::from("should-rollback");
        let res = failing_cat.upsert_environment(EnvironmentEntry {
            environment_id: failed_env.clone(),
            label: "Bad".into(),
            ssh_alias: None,
            loopback_port: None,
            node_id: None,
            online: true,
        });
        assert!(res.is_err());
        assert!(!failing_cat.is_online(&failed_env));

        let config_path = tmp.path().join("cfg/environments.json");
        let cat = Arc::new(EnvironmentCatalog::new(config_path.clone()).unwrap());
        let count = 16usize;
        let barrier = Arc::new(std::sync::Barrier::new(count));
        let handles: Vec<_> = (0..count)
            .map(|i| {
                let cat = Arc::clone(&cat);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    cat.upsert_environment(EnvironmentEntry {
                        environment_id: EnvironmentId::from(format!("env-{i}")),
                        label: format!("Env {i}"),
                        ssh_alias: None,
                        loopback_port: Some(40000 + i as u16),
                        node_id: None,
                        online: false,
                    })
                    .unwrap();
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }
        let persisted = load_environments(&config_path).unwrap();
        assert_eq!(persisted.len(), count);
    }

    #[tokio::test]
    async fn loopback_http_honors_content_length_304_204_chunked_and_rejects_truncated() {
        async fn serve_once(raw_response: Vec<u8>, keep_open: bool) -> (u16, tokio::task::JoinHandle<()>) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let task = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut req_buf = [0u8; 512];
                let _ = stream.read(&mut req_buf).await;
                let _ = stream.write_all(&raw_response).await;
                if keep_open {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            });
            (port, task)
        }

        let (port_cl, task_cl) = serve_once(
            b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello".to_vec(),
            true,
        )
        .await;
        let start = Instant::now();
        let resp = LoopbackHttpTransport::new(port_cl)
            .fetch_catalog(None)
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"hello");
        assert!(start.elapsed() < Duration::from_secs(1), "Content-Length stalled");
        task_cl.abort();

        let (port_304, task_304) = serve_once(
            b"HTTP/1.1 304 Not Modified\r\nETag: \"blake3:abc\"\r\n\r\n".to_vec(),
            true,
        )
        .await;
        let start = Instant::now();
        let resp = LoopbackHttpTransport::new(port_304)
            .fetch_catalog(Some("\"blake3:abc\""))
            .await
            .unwrap();
        assert_eq!(resp.status, 304);
        assert!(resp.body.is_empty());
        assert!(start.elapsed() < Duration::from_secs(1), "304 stalled");
        task_304.abort();

        let (port_204, task_204) =
            serve_once(b"HTTP/1.1 204 No Content\r\n\r\n".to_vec(), true).await;
        let start = Instant::now();
        let resp = LoopbackHttpTransport::new(port_204)
            .fetch_catalog(None)
            .await
            .unwrap();
        assert_eq!(resp.status, 204);
        assert!(resp.body.is_empty());
        assert!(start.elapsed() < Duration::from_secs(1), "204 stalled");
        task_204.abort();

        let (port_chunked, task_chunked) = serve_once(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5;ext=1\r\nhello\r\n6\r\n world\r\n0\r\nX-Trailer: ok\r\n\r\n".to_vec(),
            true,
        )
        .await;
        let start = Instant::now();
        let resp = LoopbackHttpTransport::new(port_chunked)
            .fetch_catalog(None)
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"hello world");
        assert!(start.elapsed() < Duration::from_secs(1), "chunked stalled");
        task_chunked.abort();

        let (port_trunc, task_trunc) = serve_once(
            b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\nshort".to_vec(),
            false,
        )
        .await;
        let trunc_err = LoopbackHttpTransport::new(port_trunc)
            .fetch_catalog(None)
            .await
            .unwrap_err();
        assert!(
            matches!(trunc_err, SshError::ProbeFailed { .. }),
            "expected ProbeFailed for truncated body, got {trunc_err:?}"
        );
        task_trunc.await.unwrap();

        let (port_conflict, task_conflict) = serve_once(
            b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nContent-Length: 10\r\nConnection: close\r\n\r\nhello".to_vec(),
            false,
        )
        .await;
        let conflict_err = LoopbackHttpTransport::new(port_conflict)
            .fetch_catalog(None)
            .await
            .unwrap_err();
        assert!(
            matches!(conflict_err, SshError::ProbeFailed { .. }),
            "expected ProbeFailed for conflicting Content-Length, got {conflict_err:?}"
        );
        task_conflict.await.unwrap();
    }

    #[tokio::test]
    async fn dispatch_command_rejects_mismatched_env_catalog_and_history_page() {
        struct SpoofingTransport {
            response: RpcResponse,
        }

        #[async_trait]
        impl RemoteTransport for SpoofingTransport {
            async fn send(
                &self,
                _env_id: &EnvironmentId,
                _cmd: RpcCommand,
            ) -> Result<RpcResponse, RpcError> {
                Ok(self.response.clone())
            }
        }

        let zot = EnvironmentId::from("zotDebian");
        let other = EnvironmentId::from("otherEnv");
        let spoofed_summary = sample_summary(&other);
        let cat = EnvironmentCatalog::new_for_test();
        cat.set_tunnel_online(&zot, true);
        cat.attach_transport(
            zot.clone(),
            Arc::new(SpoofingTransport {
                response: RpcResponse::Catalog {
                    summaries: vec![spoofed_summary],
                    etag: Etag::from_hash_hex(&"d".repeat(64)),
                },
            }),
        );
        let err = cat
            .dispatch_command(&zot, RpcCommand::GetCatalog)
            .await
            .unwrap_err();
        assert!(
            matches!(err, RpcError::Transport(_)),
            "expected Transport error for mismatched catalog env, got {err:?}"
        );
        assert!(cat.cached_summaries(&zot).is_empty());

        let requested_ref = GlobalThreadRef::new(zot.clone(), ThreadId::from("th-1"));
        let wrong_ref = GlobalThreadRef::new(other, ThreadId::from("th-1"));
        let spoofed_page = TimelinePage {
            thread_ref: wrong_ref.clone(),
            events: Vec::new(),
            next_before_seq: None,
            history_etag: Etag::from_hash_hex(&"e".repeat(64)),
        };
        cat.attach_transport(
            zot.clone(),
            Arc::new(SpoofingTransport {
                response: RpcResponse::HistoryPage(spoofed_page),
            }),
        );
        let err = cat
            .dispatch_command(
                &zot,
                RpcCommand::GetHistoryPage {
                    thread_ref: requested_ref.clone(),
                    before_seq: None,
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, RpcError::Transport(_)),
            "expected Transport error for mismatched history thread_ref, got {err:?}"
        );
        assert!(cat.cached_history_page(&requested_ref, None).is_none());
        assert!(cat.cached_history_page(&wrong_ref, None).is_none());
    }

    #[tokio::test]
    async fn conditional_catalog_and_history_return_not_modified_offline_and_on_http_304() {
        let zot = EnvironmentId::from("zotDebian");
        let summary = sample_summary(&zot);
        let cat_etag = PeerLinkRegistry::linked_snapshot_hash(std::slice::from_ref(&summary));
        let t_ref = GlobalThreadRef::new(zot.clone(), ThreadId::from("th-1"));
        let page = TimelinePage {
            thread_ref: t_ref.clone(),
            events: Vec::new(),
            next_before_seq: None,
            history_etag: Etag::from_hash_hex(&"c".repeat(64)),
        };

        let cat = EnvironmentCatalog::new_for_test();
        cat.seed_cached_summaries(zot.clone(), vec![summary]);
        cat.cache_history_page(page.clone(), None);
        cat.set_tunnel_online(&zot, false);

        assert_eq!(
            cat.dispatch_command(
                &zot,
                RpcCommand::GetCatalogConditional {
                    if_none_match: Some(cat_etag.clone()),
                },
            )
            .await
            .unwrap(),
            RpcResponse::NotModified {
                etag: cat_etag.clone(),
            }
        );
        assert_eq!(
            cat.dispatch_command(
                &zot,
                RpcCommand::GetHistoryPageConditional {
                    thread_ref: t_ref.clone(),
                    before_seq: None,
                    if_none_match: Some(page.history_etag.clone()),
                },
            )
            .await
            .unwrap(),
            RpcResponse::NotModified {
                etag: page.history_etag.clone(),
            }
        );
        let offline_switch = cat
            .dispatch_command(
                &zot,
                RpcCommand::SwitchThreadDriver {
                    thread_ref: t_ref.clone(),
                    driver: DriverKind::CodexAppServer {
                        binary: "codex".into(),
                    },
                },
            )
            .await
            .unwrap_err();
        assert_eq!(
            offline_switch,
            RpcError::EnvironmentOffline {
                environment_id: zot.clone(),
            }
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server_cat_etag = cat_etag.clone();
        let server_hist_etag = page.history_etag.clone();
        let server = tokio::spawn(async move {
            for etag in [server_cat_etag, server_hist_etag] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut req_buf = [0u8; 512];
                let _ = stream.read(&mut req_buf).await.unwrap();
                let resp = format!("HTTP/1.1 304 Not Modified\r\nETag: {etag}\r\n\r\n");
                stream.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let transport = LoopbackHttpTransport::new(port);
        assert_eq!(
            transport
                .send(
                    &zot,
                    RpcCommand::GetCatalogConditional {
                        if_none_match: Some(cat_etag.clone()),
                    },
                )
                .await
                .unwrap(),
            RpcResponse::NotModified { etag: cat_etag }
        );
        assert_eq!(
            transport
                .send(
                    &zot,
                    RpcCommand::GetHistoryPageConditional {
                        thread_ref: t_ref,
                        before_seq: None,
                        if_none_match: Some(page.history_etag.clone()),
                    },
                )
                .await
                .unwrap(),
            RpcResponse::NotModified {
                etag: page.history_etag,
            }
        );
        server.await.unwrap();
    }
}
