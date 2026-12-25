use std::collections::HashMap;
use std::fs::{self, DirBuilder};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use nacson_proto::{
    EnvironmentId, Etag, GlobalThreadRef, RpcCommand, RpcError, RpcResponse, SeqCursor,
    ShelfBucket, ThreadId, ThreadKind, ThreadSummary, TimelineEvent, TimelineEventBody,
    TimelinePage, WorkerMail,
};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;

use super::{read_frame_bytes, write_frame_bytes};

static MOCK_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct MockThread {
    summary: ThreadSummary,
    kind: ThreadKind,
    events: Vec<TimelineEvent>,
}

struct MockState {
    next_seq: u64,
    threads: HashMap<ThreadId, MockThread>,
}

impl MockState {
    fn new() -> Self {
        Self {
            next_seq: 0,
            threads: HashMap::new(),
        }
    }

    fn alloc_seq(&mut self) -> SeqCursor {
        self.next_seq += 1;
        SeqCursor(self.next_seq)
    }

    fn summaries(&self) -> Vec<ThreadSummary> {
        let mut out: Vec<ThreadSummary> =
            self.threads.values().map(|t| t.summary.clone()).collect();
        out.sort_by(|a, b| a.thread_ref.thread_id.cmp(&b.thread_ref.thread_id));
        out
    }

    fn catalog_etag(summaries: &[ThreadSummary]) -> Etag {
        let bytes = postcard::to_allocvec(summaries).unwrap_or_default();
        fnv_etag(&bytes)
    }

    fn build_page(thread: &MockThread) -> TimelinePage {
        let raw = postcard::to_allocvec(&thread.events).unwrap_or_default();
        TimelinePage {
            thread_ref: thread.summary.thread_ref.clone(),
            events: thread.events.clone(),
            next_before_seq: None,
            history_etag: fnv_etag(&raw),
        }
    }

    fn append_event(
        &mut self,
        thread_id: &ThreadId,
        body: TimelineEventBody,
        delta_tx: &broadcast::Sender<TimelineEvent>,
    ) -> Result<SeqCursor, RpcError> {
        let seq = self.alloc_seq();
        let thread = self
            .threads
            .get_mut(thread_id)
            .ok_or_else(|| RpcError::NotFound(thread_id.0.clone()))?;
        let event = TimelineEvent {
            seq,
            thread_ref: thread.summary.thread_ref.clone(),
            timestamp_ms: seq.0 as i64,
            body,
        };
        thread.events.push(event.clone());
        thread.summary.last_seq = seq;
        thread.summary.history_etag = Self::build_page(thread).history_etag;
        let _ = delta_tx.send(event);
        Ok(seq)
    }

    fn replay_since(&self, since: SeqCursor) -> Vec<TimelineEvent> {
        let mut events: Vec<TimelineEvent> = self
            .threads
            .values()
            .flat_map(|t| t.events.iter().filter(|e| e.seq.0 > since.0).cloned())
            .collect();
        events.sort_by_key(|e| e.seq);
        events
    }
}

pub(crate) struct MockServerHandle {
    dir: PathBuf,
    socket_path: PathBuf,
    shutdown_tx: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}

impl MockServerHandle {
    pub(crate) fn start() -> Self {
        let dir = create_private_temp_dir();
        let socket_path = dir.join("mock.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind mock unix socket");
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let state = Arc::new(Mutex::new(MockState::new()));
        let (delta_tx, _) = broadcast::channel(256);

        let task = tokio::spawn(serve_mock(listener, state, delta_tx, shutdown_rx));
        Self {
            dir,
            socket_path,
            shutdown_tx,
            task: Some(task),
        }
    }

    pub(crate) fn socket_path(&self) -> &Path {
        &self.socket_path
    }
}

impl Drop for MockServerHandle {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            task.abort();
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn create_private_temp_dir() -> PathBuf {
    let base = std::env::temp_dir();
    let pid = std::process::id();
    for _ in 0..64 {
        let seq = MOCK_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = base.join(format!("ngm-{pid}-{seq}"));
        match DirBuilder::new().mode(0o700).create(&path) {
            Ok(()) => return path,
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(err) => panic!("failed to create mock socket dir {}: {err}", path.display()),
        }
    }
    panic!("exhausted attempts creating mock socket temp dir");
}

fn fnv_etag(bytes: &[u8]) -> Etag {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    Etag::from_hash_hex(&format!("{hash:016x}"))
}

async fn serve_mock(
    listener: UnixListener,
    state: Arc<Mutex<MockState>>,
    delta_tx: broadcast::Sender<TimelineEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut clients = tokio::task::JoinSet::new();
    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else { continue };
                let client_state = Arc::clone(&state);
                let client_tx = delta_tx.clone();
                let client_shutdown = shutdown_rx.clone();
                clients.spawn(async move {
                    handle_mock_client(stream, client_state, client_tx, client_shutdown).await;
                });
            }
            Some(_) = clients.join_next(), if !clients.is_empty() => {}
        }
    }
    clients.abort_all();
}

async fn handle_mock_client(
    mut stream: UnixStream,
    state: Arc<Mutex<MockState>>,
    delta_tx: broadcast::Sender<TimelineEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let Ok(Some(bytes)) = read_frame_bytes(&mut stream).await else {
        return;
    };
    let Ok(cmd) = postcard::from_bytes::<RpcCommand>(&bytes) else {
        return;
    };

    if let RpcCommand::SubscribeDeltas { since } = cmd {
        let (replay, mut rx) = {
            let rx = delta_tx.subscribe();
            let guard = state.lock().unwrap_or_else(|e| e.into_inner());
            (guard.replay_since(since), rx)
        };
        let mut last_seq = replay.last().map_or(since.0, |e| e.seq.0);
        let Ok(replay_bytes) = postcard::to_allocvec(&RpcResponse::Deltas { events: replay })
        else {
            return;
        };
        if write_frame_bytes(&mut stream, &replay_bytes).await.is_err() {
            return;
        }
        loop {
            tokio::select! {
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        return;
                    }
                }
                recv = rx.recv() => match recv {
                    Ok(event) if event.seq.0 > last_seq => {
                        let next_seq = event.seq.0;
                        let Ok(event_bytes) = postcard::to_allocvec(&event) else {
                            return;
                        };
                        if write_frame_bytes(&mut stream, &event_bytes).await.is_err() {
                            return;
                        }
                        last_seq = next_seq;
                    }
                    Ok(_) => {}
                    Err(RecvError::Lagged(_)) | Err(RecvError::Closed) => return,
                }
            }
        }
    }

    let resp = dispatch_mock_cmd(&state, &delta_tx, cmd);
    if let Ok(resp_bytes) = postcard::to_allocvec(&resp) {
        let _ = write_frame_bytes(&mut stream, &resp_bytes).await;
    }
}

fn dispatch_mock_cmd(
    state: &Arc<Mutex<MockState>>,
    delta_tx: &broadcast::Sender<TimelineEvent>,
    cmd: RpcCommand,
) -> RpcResponse {
    let mut guard = state.lock().unwrap_or_else(|e| e.into_inner());
    match cmd {
        RpcCommand::GetCatalog => {
            let summaries = guard.summaries();
            let etag = MockState::catalog_etag(&summaries);
            RpcResponse::Catalog { summaries, etag }
        }
        RpcCommand::GetCatalogConditional { if_none_match } => {
            let summaries = guard.summaries();
            let etag = MockState::catalog_etag(&summaries);
            if if_none_match.as_ref() == Some(&etag) {
                RpcResponse::NotModified { etag }
            } else {
                RpcResponse::Catalog { summaries, etag }
            }
        }
        RpcCommand::GetHistoryPage { thread_ref, .. } => {
            mock_history_page(&guard, &thread_ref, None)
        }
        RpcCommand::GetHistoryPageConditional {
            thread_ref,
            if_none_match,
            ..
        } => mock_history_page(&guard, &thread_ref, if_none_match.as_ref()),
        RpcCommand::CreateThread {
            thread_id,
            title,
            kind,
            provenance,
            pinned,
        } => {
            if guard.threads.contains_key(&thread_id) {
                return RpcResponse::Error(RpcError::InvalidRequest(format!(
                    "thread already exists: {thread_id}"
                )));
            }
            let seq = guard.alloc_seq();
            let thread_ref = GlobalThreadRef::new(EnvironmentId::local(), thread_id.clone());
            let event = TimelineEvent {
                seq,
                thread_ref: thread_ref.clone(),
                timestamp_ms: seq.0 as i64,
                body: TimelineEventBody::ThreadCreated {
                    title: title.clone(),
                    kind: kind.clone(),
                    provenance: provenance.clone(),
                },
            };
            let bucket = if pinned {
                ShelfBucket::Pinned
            } else {
                ShelfBucket::Working
            };
            let project_id = match &kind {
                ThreadKind::WorktreeAgent { project_id, .. } => Some(project_id.clone()),
                _ => None,
            };
            let history_etag = fnv_etag(&postcard::to_allocvec(&vec![&event]).unwrap_or_default());
            let summary = ThreadSummary::new_bounded(
                thread_ref,
                title,
                kind.tag(),
                project_id,
                bucket,
                false,
                false,
                provenance.map(|p| p.parent_thread),
                None,
                history_etag,
                seq,
            );
            guard.threads.insert(
                thread_id,
                MockThread {
                    summary,
                    kind,
                    events: vec![event.clone()],
                },
            );
            let _ = delta_tx.send(event);
            RpcResponse::Ack { seq }
        }
        RpcCommand::AppendPrompt {
            thread_ref,
            text,
            trigger_source,
        } => match guard.append_event(
            &thread_ref.thread_id,
            TimelineEventBody::PromptAppended {
                text,
                trigger_source,
            },
            delta_tx,
        ) {
            Ok(seq) => RpcResponse::Ack { seq },
            Err(err) => RpcResponse::Error(err),
        },
        RpcCommand::SetPinned { thread_ref, pinned } => {
            if let Some(thread) = guard.threads.get_mut(&thread_ref.thread_id) {
                thread.summary.bucket = if pinned {
                    ShelfBucket::Pinned
                } else {
                    ShelfBucket::Working
                };
            }
            match guard.append_event(
                &thread_ref.thread_id,
                TimelineEventBody::PinnedChanged { pinned },
                delta_tx,
            ) {
                Ok(seq) => RpcResponse::Ack { seq },
                Err(err) => RpcResponse::Error(err),
            }
        }
        RpcCommand::SnoozeThread {
            thread_ref,
            snoozed,
        } => {
            if let Some(thread) = guard.threads.get_mut(&thread_ref.thread_id) {
                thread.summary.bucket = if snoozed {
                    ShelfBucket::Snoozed
                } else {
                    ShelfBucket::Working
                };
            }
            match guard.append_event(
                &thread_ref.thread_id,
                TimelineEventBody::SnoozedChanged { snoozed },
                delta_tx,
            ) {
                Ok(seq) => RpcResponse::Ack { seq },
                Err(err) => RpcResponse::Error(err),
            }
        }
        RpcCommand::SettleThread { thread_ref } => {
            if let Some(thread) = guard.threads.get_mut(&thread_ref.thread_id) {
                thread.summary.bucket = ShelfBucket::Settled;
            }
            match guard.append_event(
                &thread_ref.thread_id,
                TimelineEventBody::Settled,
                delta_tx,
            ) {
                Ok(seq) => RpcResponse::Ack { seq },
                Err(err) => RpcResponse::Error(err),
            }
        }
        RpcCommand::ResolveGate {
            thread_ref,
            gate_id,
            approved,
            answer,
        } => match guard.append_event(
            &thread_ref.thread_id,
            TimelineEventBody::GateResolved {
                gate_id,
                approved,
                answer,
            },
            delta_tx,
        ) {
            Ok(seq) => RpcResponse::Ack { seq },
            Err(err) => RpcResponse::Error(err),
        },
        RpcCommand::DeliverWorkerMail { mail } => {
            let child_id = match &mail {
                WorkerMail::WorkerDone { child, .. }
                | WorkerMail::WorkerFailed { child, .. }
                | WorkerMail::DecisionGateRequested { child, .. } => child.thread_id.clone(),
            };
            match guard.append_event(
                &child_id,
                TimelineEventBody::WorkerMailReceived { mail },
                delta_tx,
            ) {
                Ok(seq) => RpcResponse::Ack { seq },
                Err(err) => RpcResponse::Error(err),
            }
        }
        RpcCommand::SwitchThreadDriver { thread_ref, driver } => {
            let Some(thread) = guard.threads.get_mut(&thread_ref.thread_id) else {
                return RpcResponse::Error(RpcError::NotFound(thread_ref.thread_id.0));
            };
            match &mut thread.kind {
                ThreadKind::WorktreeAgent { driver: stored, .. }
                | ThreadKind::BotSession { driver: stored, .. } => *stored = driver.clone(),
                ThreadKind::BotGroupRoom { .. } => {
                    return RpcResponse::Error(RpcError::InvalidRequest(format!(
                        "thread {} is a BotGroupRoom and has no driver",
                        thread_ref.thread_id
                    )));
                }
            }
            match guard.append_event(
                &thread_ref.thread_id,
                TimelineEventBody::DriverSwitched { driver },
                delta_tx,
            ) {
                Ok(seq) => RpcResponse::Ack { seq },
                Err(err) => RpcResponse::Error(err),
            }
        }
        RpcCommand::GetDiffSnapshot { .. } => RpcResponse::DiffSnapshot { files: Vec::new() },
        RpcCommand::ExpandFilePatch { rel_path, .. } => RpcResponse::FilePatch {
            rel_path,
            patch: String::new(),
        },
        RpcCommand::StageDiffHunk {
            thread_ref,
            rel_path,
            hunk_patch,
            staged: _,
        } => {
            if rel_path.trim().is_empty() || hunk_patch.trim().is_empty() {
                return RpcResponse::Error(RpcError::InvalidRequest(
                    "stage hunk path and patch must not be empty".into(),
                ));
            }
            if !guard.threads.contains_key(&thread_ref.thread_id) {
                return RpcResponse::Error(RpcError::NotFound(thread_ref.thread_id.0));
            }
            RpcResponse::Ack {
                seq: SeqCursor(guard.next_seq),
            }
        }
        RpcCommand::StopThreadRun { thread_ref } => match guard.append_event(
            &thread_ref.thread_id,
            TimelineEventBody::ActiveRunChanged { run_id: None },
            delta_tx,
        ) {
            Ok(seq) => RpcResponse::Ack { seq },
            Err(err) => RpcResponse::Error(err),
        },
        RpcCommand::CommitWorktree {
            thread_ref,
            message,
        } => {
            if message.trim().is_empty() {
                return RpcResponse::Error(RpcError::InvalidRequest(
                    "commit message must not be empty".into(),
                ));
            }
            if !guard.threads.contains_key(&thread_ref.thread_id) {
                return RpcResponse::Error(RpcError::NotFound(thread_ref.thread_id.0));
            }
            RpcResponse::CommitCreated {
                commit_oid: "0123456789abcdef0123456789abcdef01234567".into(),
            }
        }
        RpcCommand::PushWorktree { thread_ref, remote } => {
            let Some(thread) = guard.threads.get(&thread_ref.thread_id) else {
                return RpcResponse::Error(RpcError::NotFound(thread_ref.thread_id.0));
            };
            let ThreadKind::WorktreeAgent { branch, .. } = &thread.kind else {
                return RpcResponse::Error(RpcError::InvalidRequest(format!(
                    "thread {} is not a WorktreeAgent",
                    thread_ref.thread_id
                )));
            };
            RpcResponse::BranchPushed {
                remote,
                branch: branch.clone(),
            }
        }
        RpcCommand::OpenWorktreePr {
            thread_ref, title, ..
        } => {
            if title.trim().is_empty() {
                return RpcResponse::Error(RpcError::InvalidRequest(
                    "pull request title must not be empty".into(),
                ));
            }
            let pr_url = format!("https://example.invalid/pr/{}", thread_ref.thread_id);
            match guard.append_event(
                &thread_ref.thread_id,
                TimelineEventBody::PullRequestLinked {
                    pr_url: pr_url.clone(),
                },
                delta_tx,
            ) {
                Ok(_) => RpcResponse::PullRequestOpened { pr_url },
                Err(err) => RpcResponse::Error(err),
            }
        }
        RpcCommand::SubscribeDeltas { .. } => {
            RpcResponse::Error(RpcError::InvalidRequest("handled on stream path".into()))
        }
    }
}

fn mock_history_page(
    guard: &MockState,
    thread_ref: &GlobalThreadRef,
    if_none_match: Option<&Etag>,
) -> RpcResponse {
    let Some(thread) = guard.threads.get(&thread_ref.thread_id) else {
        return RpcResponse::Error(RpcError::NotFound(thread_ref.thread_id.0.clone()));
    };
    let page = MockState::build_page(thread);
    if if_none_match == Some(&page.history_etag) {
        RpcResponse::NotModified {
            etag: page.history_etag,
        }
    } else {
        RpcResponse::HistoryPage(page)
    }
}
