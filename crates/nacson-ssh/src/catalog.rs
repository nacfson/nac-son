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
const MAX_LOOPBACK_HTTP_BODY_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnvironmentEntry {
    pub environment_id: EnvironmentId,
    pub label: String,
    pub ssh_alias: Option<String>,
    pub loopback_port: Option<u16>,
    pub node_id: Option<NodeId>,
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

#[async_trait]
impl RemoteTransport for LoopbackHttpTransport {
    async fn send(
        &self,
        env_id: &EnvironmentId,
        cmd: RpcCommand,
    ) -> Result<RpcResponse, RpcError> {
        match cmd {
            RpcCommand::GetCatalog => {
                let resp = self
                    .fetch_catalog(None)
                    .await
                    .map_err(|_| RpcError::EnvironmentOffline {
                        environment_id: env_id.clone(),
                    })?;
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
            RpcCommand::GetHistoryPage {
                thread_ref,
                before_seq,
            } => {
                let resp = self
                    .fetch_history(thread_ref.thread_id.as_str(), before_seq, None)
                    .await
                    .map_err(|_| RpcError::EnvironmentOffline {
                        environment_id: env_id.clone(),
                    })?;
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
        let snapshot = {
            let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
            inner.entries.insert(entry.environment_id.clone(), entry);
            inner.entries.values().cloned().collect::<Vec<_>>()
        };
        if let Some(path) = &self.config_path {
            save_environments(path, &snapshot)?;
        }
        Ok(())
    }

    pub fn save(&self) -> Result<(), SshError> {
        let Some(path) = &self.config_path else {
            return Ok(());
        };
        let snapshot = {
            let inner = self.inner.read().unwrap_or_else(|e| e.into_inner());
            inner.entries.values().cloned().collect::<Vec<_>>()
        };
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
                RpcCommand::GetHistoryPage {
                    thread_ref,
                    before_seq,
                } => self
                    .cached_history_page(&thread_ref, before_seq)
                    .map(RpcResponse::HistoryPage)
                    .ok_or_else(|| RpcError::EnvironmentOffline {
                        environment_id: env_id.clone(),
                    }),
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

        let requested_before_seq = match &cmd {
            RpcCommand::GetHistoryPage { before_seq, .. } => Some(*before_seq),
            _ => None,
        };
        let resp = transport.send(env_id, cmd).await?;
        match &resp {
            RpcResponse::Catalog { summaries, .. } => {
                self.seed_cached_summaries(env_id.clone(), summaries.clone());
            }
            RpcResponse::HistoryPage(page) => {
                if let Some(before_seq) = requested_before_seq {
                    self.cache_history_page(page.clone(), before_seq);
                }
            }
            _ => {}
        }
        Ok(resp)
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
    if !path.starts_with('/') || path.contains(['\r', '\n', ' ']) {
        return Err(SshError::InvalidConfig(format!(
            "invalid loopback HTTP path: {path}"
        )));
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

        let mut raw = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let n = stream.read(&mut chunk).await?;
            if n == 0 {
                break;
            }
            if raw.len() + n > MAX_LOOPBACK_HTTP_BODY_BYTES {
                return Err(SshError::ProbeFailed {
                    port,
                    reason: "loopback HTTP response exceeded size cap".into(),
                });
            }
            raw.extend_from_slice(&chunk[..n]);
        }

        let Some(split) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
            return Err(SshError::ProbeFailed {
                port,
                reason: "malformed HTTP response headers".into(),
            });
        };
        let head = std::str::from_utf8(&raw[..split]).map_err(|_| SshError::ProbeFailed {
            port,
            reason: "non-utf8 HTTP response headers".into(),
        })?;
        let mut lines = head.split("\r\n");
        let status_line = lines.next().unwrap_or("");
        let status = status_line
            .split_ascii_whitespace()
            .nth(1)
            .and_then(|s| s.parse::<u16>().ok())
            .ok_or_else(|| SshError::ProbeFailed {
                port,
                reason: format!("invalid HTTP status line: {status_line:?}"),
            })?;
        let mut etag = None;
        for line in lines {
            if let Some((name, value)) = line.split_once(':')
                && name.trim().eq_ignore_ascii_case("etag")
            {
                etag = Some(Etag::from_hash_hex(value.trim()));
            }
        }
        let body_bytes = if status == 304 {
            Vec::new()
        } else {
            raw[split + 4..].to_vec()
        };
        Ok(LoopbackHttpResponse {
            status,
            etag,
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
}
