use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Arc, Mutex};

use arc_swap::ArcSwap;
use nacson_proto::{
    DriverKind, EnvironmentId, Etag, GlobalThreadRef, ProjectId, Provenance, RunId, SeqCursor,
    ShelfBucket, ThreadId, ThreadKind, ThreadKindTag, ThreadSummary, TimelineEvent, TriggerSource,
    WorkerMail,
};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::shelf::{compute_shelf_bucket, extract_mentions};
use crate::snapshot::{PrebuiltPayload, SnapshotError};

mod commands;
mod sql;

use commands::ApplyCtx;

const DELTA_CHANNEL_CAPACITY: usize = 1024;
pub const MAX_DELTA_REPLAY_EVENTS: usize = 1_000;

#[derive(Debug, thiserror::Error)]
pub enum CoreError {
    #[error("thread not found: {0}")]
    ThreadNotFound(ThreadId),
    #[error("thread already exists: {0}")]
    ThreadAlreadyExists(ThreadId),
    #[error("gate not found: {gate_id} on thread {thread_id}")]
    GateNotFound {
        thread_id: ThreadId,
        gate_id: String,
    },
    #[error("invalid state: {0}")]
    InvalidState(String),
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("snapshot error: {0}")]
    Snapshot(#[from] SnapshotError),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MentionContext {
    pub handle: String,
    pub thread_ref: GlobalThreadRef,
    pub title: String,
    pub kind: ThreadKindTag,
    pub bucket: ShelfBucket,
    pub diff_stats: Option<(u32, u32)>,
    pub summary_etag: Etag,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoreCommand {
    CreateThread {
        thread_id: ThreadId,
        title: String,
        kind: ThreadKind,
        provenance: Option<Provenance>,
        pinned: bool,
    },
    AppendPrompt {
        thread_id: ThreadId,
        text: String,
        trigger_source: TriggerSource,
    },
    SetActiveRun {
        thread_id: ThreadId,
        run_id: Option<RunId>,
    },
    RequestGate {
        thread_id: ThreadId,
        gate_id: String,
        question: String,
    },
    ResolveGate {
        thread_id: ThreadId,
        gate_id: String,
        approved: bool,
        answer: Option<String>,
    },
    DeliverWorkerMail {
        mail: WorkerMail,
    },
    RecordTokenUsage {
        thread_id: ThreadId,
        tokens_used: u64,
    },
    SetPinned {
        thread_id: ThreadId,
        pinned: bool,
    },
    SnoozeThread {
        thread_id: ThreadId,
        snoozed: bool,
    },
    SettleThread {
        thread_id: ThreadId,
    },
    SwitchThreadDriver {
        thread_id: ThreadId,
        driver: DriverKind,
    },
    LinkPullRequest {
        thread_id: ThreadId,
        pr_url: String,
    },
}

#[derive(Clone)]
struct ThreadRecord {
    thread_id: ThreadId,
    title: String,
    kind: ThreadKind,
    provenance: Option<Provenance>,
    pinned: bool,
    active_run_id: Option<RunId>,
    snoozed: bool,
    settled: bool,
    unread_result: bool,
    failed: bool,
    diff_added: Option<u32>,
    diff_removed: Option<u32>,
    mail_count: usize,
    last_seq: SeqCursor,
    open_gates: BTreeMap<String, String>,
}

impl ThreadRecord {
    fn new(
        thread_id: ThreadId,
        title: String,
        kind: ThreadKind,
        provenance: Option<Provenance>,
        pinned: bool,
    ) -> Self {
        Self {
            thread_id,
            title,
            kind,
            provenance,
            pinned,
            active_run_id: None,
            snoozed: false,
            settled: false,
            unread_result: false,
            failed: false,
            diff_added: None,
            diff_removed: None,
            mail_count: 0,
            last_seq: SeqCursor(0),
            open_gates: BTreeMap::new(),
        }
    }

    fn bucket(&self) -> ShelfBucket {
        self.bucket_with_gate_count(self.open_gates.len())
    }

    fn bucket_with_gate_count(&self, gate_count: usize) -> ShelfBucket {
        compute_shelf_bucket(
            self.pinned,
            gate_count > 0,
            self.unread_result,
            self.failed,
            self.active_run_id.is_some(),
            self.snoozed,
        )
    }

    fn project_id(&self) -> Option<ProjectId> {
        match &self.kind {
            ThreadKind::WorktreeAgent { project_id, .. } => Some(project_id.clone()),
            ThreadKind::BotSession { .. } | ThreadKind::BotGroupRoom { .. } => None,
        }
    }

    fn bot_profile(&self) -> Option<&str> {
        match &self.kind {
            ThreadKind::BotSession { profile, .. } => Some(profile.as_str()),
            ThreadKind::WorktreeAgent { .. } | ThreadKind::BotGroupRoom { .. } => None,
        }
    }

    fn diff_stats(&self) -> Option<(u32, u32)> {
        match (self.diff_added, self.diff_removed) {
            (Some(added), Some(removed)) => Some((added, removed)),
            _ => None,
        }
    }

    fn to_summary(&self, env_id: &EnvironmentId, history_etag: Etag) -> ThreadSummary {
        ThreadSummary::new_bounded(
            GlobalThreadRef::new(env_id.clone(), self.thread_id.clone()),
            self.title.clone(),
            self.kind.tag(),
            self.project_id(),
            self.bucket(),
            self.unread_result || self.failed,
            !self.open_gates.is_empty(),
            self.provenance.as_ref().map(|p| p.parent_thread.clone()),
            self.diff_stats(),
            history_etag,
            self.last_seq,
        )
    }
}

struct MentionIndexEntry {
    summary: ThreadSummary,
    bot_profile: Option<String>,
    pinned: bool,
    settled: bool,
}

struct CatalogState {
    summaries: Vec<ThreadSummary>,
    payload: Arc<PrebuiltPayload>,
    mention_index: Vec<MentionIndexEntry>,
}

struct StoreInner {
    conn: Connection,
    threads: HashMap<ThreadId, ThreadRecord>,
    thread_etags: HashMap<ThreadId, Etag>,
}

impl StoreInner {
    fn subscribe_deltas_checked(
        &self,
        env_id: &EnvironmentId,
        delta_tx: &broadcast::Sender<TimelineEvent>,
        since: SeqCursor,
    ) -> Result<(Vec<TimelineEvent>, bool, broadcast::Receiver<TimelineEvent>), CoreError> {
        let rx = delta_tx.subscribe();
        let (events, truncated) =
            sql::load_events_after(&self.conn, env_id, since, MAX_DELTA_REPLAY_EVENTS)?;
        Ok((events, truncated, rx))
    }
}

pub struct StateStore {
    env_id: EnvironmentId,
    inner: Mutex<StoreInner>,
    catalog: ArcSwap<CatalogState>,
    tail_pages: ArcSwap<HashMap<ThreadId, Arc<PrebuiltPayload>>>,
    delta_tx: broadcast::Sender<TimelineEvent>,
}

impl StateStore {
    pub fn open(db_path: &Path, env_id: EnvironmentId) -> Result<Arc<Self>, CoreError> {
        let conn = Connection::open(db_path)?;
        sql::init_schema(&conn)?;

        let threads = sql::load_threads(&conn)?;
        let mut tail_map = HashMap::with_capacity(threads.len());
        let mut thread_etags = HashMap::with_capacity(threads.len());
        for thread_id in threads.keys() {
            let page = sql::load_history_page(&conn, &env_id, thread_id, None)?;
            thread_etags.insert(thread_id.clone(), page.etag.clone());
            tail_map.insert(thread_id.clone(), page);
        }
        let catalog_state = build_catalog_state(&env_id, &threads, &thread_etags, &[], &[])?;
        let (delta_tx, _) = broadcast::channel(DELTA_CHANNEL_CAPACITY);

        Ok(Arc::new(Self {
            env_id,
            inner: Mutex::new(StoreInner {
                conn,
                threads,
                thread_etags,
            }),
            catalog: ArcSwap::from_pointee(catalog_state),
            tail_pages: ArcSwap::from_pointee(tail_map),
            delta_tx,
        }))
    }

    pub fn apply(&self, cmd: CoreCommand) -> Result<SeqCursor, CoreError> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mention_snapshot =
            matches!(cmd, CoreCommand::AppendPrompt { .. }).then(|| self.catalog.load_full());
        let StoreInner {
            conn,
            threads,
            thread_etags,
        } = &mut *inner;

        let tx = conn.transaction()?;
        let (final_seq, pending_events, updated_threads, staged_pages, catalog_state) = {
            let mut ctx = ApplyCtx::new(&tx, &self.env_id, threads);
            let final_seq = match cmd {
                CoreCommand::CreateThread {
                    thread_id,
                    title,
                    kind,
                    provenance,
                    pinned,
                } => {
                    commands::apply_create_thread(&mut ctx, thread_id, title, kind, provenance, pinned)?
                }
                CoreCommand::AppendPrompt {
                    thread_id,
                    text,
                    trigger_source,
                } => commands::apply_append_prompt(
                    &mut ctx,
                    thread_id,
                    text,
                    trigger_source,
                    mention_snapshot.as_deref(),
                )?,
                CoreCommand::SetActiveRun { thread_id, run_id } => {
                    commands::apply_set_active_run(&mut ctx, thread_id, run_id)?
                }
                CoreCommand::RequestGate {
                    thread_id,
                    gate_id,
                    question,
                } => commands::apply_request_gate(&mut ctx, thread_id, gate_id, question)?,
                CoreCommand::ResolveGate {
                    thread_id,
                    gate_id,
                    approved,
                    answer,
                } => {
                    commands::apply_resolve_gate(&mut ctx, thread_id, gate_id, approved, answer)?
                }
                CoreCommand::DeliverWorkerMail { mail } => {
                    commands::apply_deliver_worker_mail(&mut ctx, mail)?
                }
                CoreCommand::RecordTokenUsage {
                    thread_id,
                    tokens_used,
                } => commands::apply_record_token_usage(&mut ctx, thread_id, tokens_used)?,
                CoreCommand::SetPinned { thread_id, pinned } => {
                    commands::apply_set_pinned(&mut ctx, thread_id, pinned)?
                }
                CoreCommand::SnoozeThread { thread_id, snoozed } => {
                    commands::apply_snooze_thread(&mut ctx, thread_id, snoozed)?
                }
                CoreCommand::SettleThread { thread_id } => {
                    commands::apply_settle_thread(&mut ctx, thread_id)?
                }
                CoreCommand::SwitchThreadDriver { thread_id, driver } => {
                    commands::apply_switch_thread_driver(&mut ctx, thread_id, driver)?
                }
                CoreCommand::LinkPullRequest { thread_id, pr_url } => {
                    commands::apply_link_pull_request(&mut ctx, thread_id, pr_url)?
                }
            };

            let mut staged_pages: Vec<(ThreadId, Arc<PrebuiltPayload>)> = Vec::new();
            for tid in &ctx.touched_pages {
                if staged_pages.iter().any(|(existing, _)| existing == tid) {
                    continue;
                }
                let page = sql::load_history_page(ctx.tx, ctx.env_id, tid, None)?;
                staged_pages.push((tid.clone(), page));
            }
            let catalog_state = Arc::new(build_catalog_state(
                ctx.env_id,
                ctx.threads,
                thread_etags,
                &ctx.updated_threads,
                &staged_pages,
            )?);
            (
                final_seq,
                ctx.pending_events,
                ctx.updated_threads,
                staged_pages,
                catalog_state,
            )
        };

        let next_tail_map = if !staged_pages.is_empty() {
            let mut map = (**self.tail_pages.load()).clone();
            for (tid, page) in &staged_pages {
                map.insert(tid.clone(), page.clone());
            }
            Some(Arc::new(map))
        } else {
            None
        };

        tx.commit()?;

        for rec in updated_threads {
            threads.insert(rec.thread_id.clone(), rec);
        }
        for (tid, page) in staged_pages {
            thread_etags.insert(tid, page.etag.clone());
        }
        if let Some(map) = next_tail_map {
            self.tail_pages.store(map);
        }
        self.catalog.store(catalog_state);
        for event in pending_events {
            let _ = self.delta_tx.send(event);
        }
        Ok(final_seq)
    }

    pub fn catalog_snapshot(&self) -> Arc<PrebuiltPayload> {
        self.catalog.load().payload.clone()
    }

    pub fn history_page_snapshot(
        &self,
        thread_id: &ThreadId,
        before_seq: Option<SeqCursor>,
    ) -> Result<Arc<PrebuiltPayload>, CoreError> {
        if before_seq.is_none() {
            return self
                .tail_pages
                .load()
                .get(thread_id)
                .cloned()
                .ok_or_else(|| CoreError::ThreadNotFound(thread_id.clone()));
        }

        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if !inner.threads.contains_key(thread_id) {
            return Err(CoreError::ThreadNotFound(thread_id.clone()));
        }
        sql::load_history_page(&inner.conn, &self.env_id, thread_id, before_seq)
    }

    pub fn try_load_events_after(
        &self,
        since: SeqCursor,
        limit: usize,
    ) -> Result<Vec<TimelineEvent>, CoreError> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        sql::load_events_after(&inner.conn, &self.env_id, since, limit).map(|(events, _)| events)
    }

    pub fn subscribe_deltas_checked(
        &self,
        since: SeqCursor,
    ) -> Result<(Vec<TimelineEvent>, bool, broadcast::Receiver<TimelineEvent>), CoreError> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.subscribe_deltas_checked(&self.env_id, &self.delta_tx, since)
    }

    pub fn subscribe_deltas(
        &self,
        since: SeqCursor,
    ) -> (Vec<TimelineEvent>, broadcast::Receiver<TimelineEvent>) {
        match self.subscribe_deltas_checked(since) {
            Ok((events, _truncated, rx)) => (events, rx),
            Err(err) => {
                eprintln!(
                    "nacson-core: subscribe_deltas replay failed for since={}: {err}",
                    since.0
                );
                (Vec::new(), self.delta_tx.subscribe())
            }
        }
    }

    pub fn thread_bucket(&self, thread_id: &ThreadId) -> Result<ShelfBucket, CoreError> {
        self.catalog
            .load()
            .summaries
            .iter()
            .find(|s| &s.thread_ref.thread_id == thread_id)
            .map(|s| s.bucket)
            .ok_or_else(|| CoreError::ThreadNotFound(thread_id.clone()))
    }

    pub fn active_pinned_bot(&self, profile: &str) -> Result<ThreadId, CoreError> {
        self.catalog
            .load()
            .mention_index
            .iter()
            .filter(|entry| {
                !entry.settled && entry.pinned && entry.bot_profile.as_deref() == Some(profile)
            })
            .max_by_key(|entry| entry.summary.last_seq)
            .map(|entry| entry.summary.thread_ref.thread_id.clone())
            .ok_or_else(|| CoreError::ThreadNotFound(ThreadId::from(format!("bot:{profile}"))))
    }

    pub fn mail_count(&self, thread_id: &ThreadId) -> Result<usize, CoreError> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .threads
            .get(thread_id)
            .map(|rec| rec.mail_count)
            .ok_or_else(|| CoreError::ThreadNotFound(thread_id.clone()))
    }

    pub fn worktree_branch(&self, thread_id: &ThreadId) -> Result<String, CoreError> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let rec = inner
            .threads
            .get(thread_id)
            .ok_or_else(|| CoreError::ThreadNotFound(thread_id.clone()))?;
        match &rec.kind {
            ThreadKind::WorktreeAgent { branch, .. } => Ok(branch.clone()),
            ThreadKind::BotSession { .. } | ThreadKind::BotGroupRoom { .. } => {
                Err(CoreError::InvalidState(format!(
                    "thread {thread_id} is not a WorktreeAgent"
                )))
            }
        }
    }

    pub fn summaries(&self) -> Vec<ThreadSummary> {
        self.catalog.load().summaries.clone()
    }

    pub fn latest_seq(&self) -> SeqCursor {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .threads
            .values()
            .map(|rec| rec.last_seq)
            .max()
            .unwrap_or(SeqCursor(0))
    }

    pub fn prompt_mentions(&self, seq: SeqCursor) -> Result<Vec<MentionContext>, CoreError> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        sql::load_prompt_mentions(&inner.conn, seq)
    }

    pub fn resolve_mentions(&self, text: &str) -> Vec<MentionContext> {
        let catalog = self.catalog.load();
        resolve_mentions_in_index(text, &catalog.mention_index)
    }
}

fn resolve_mentions_in_index(text: &str, index: &[MentionIndexEntry]) -> Vec<MentionContext> {
    let mut resolved = Vec::new();
    for handle in extract_mentions(text) {
        if let Some(entry) = find_mention_entry(&handle, index) {
            resolved.push(MentionContext {
                handle,
                thread_ref: entry.summary.thread_ref.clone(),
                title: entry.summary.title.clone(),
                kind: entry.summary.kind,
                bucket: entry.summary.bucket,
                diff_stats: entry.summary.diff_stats,
                summary_etag: entry.summary.history_etag.clone(),
            });
        }
    }
    resolved
}

fn find_mention_entry<'a>(
    handle: &str,
    index: &'a [MentionIndexEntry],
) -> Option<&'a MentionIndexEntry> {
    index
        .iter()
        .filter(|e| !e.settled && e.bot_profile.as_deref() == Some(handle))
        .max_by_key(|e| (e.pinned, e.summary.last_seq))
        .or_else(|| {
            index
                .iter()
                .filter(|e| e.summary.thread_ref.thread_id.as_str() == handle)
                .max_by_key(|e| (!e.settled, e.summary.last_seq))
        })
        .or_else(|| {
            index
                .iter()
                .filter(|e| e.summary.title.strip_prefix('@').unwrap_or(&e.summary.title) == handle)
                .max_by_key(|e| (!e.settled, e.pinned, e.summary.last_seq))
        })
        .or_else(|| {
            index
                .iter()
                .filter(|e| e.bot_profile.as_deref() == Some(handle))
                .max_by_key(|e| e.summary.last_seq)
        })
}

fn build_catalog_state(
    env_id: &EnvironmentId,
    threads: &HashMap<ThreadId, ThreadRecord>,
    thread_etags: &HashMap<ThreadId, Etag>,
    updated_threads: &[ThreadRecord],
    staged_pages: &[(ThreadId, Arc<PrebuiltPayload>)],
) -> Result<CatalogState, CoreError> {
    let empty_etag = Etag::from_hash_hex(blake3::hash(b"").to_hex().as_str());
    let updated_map: HashMap<&ThreadId, &ThreadRecord> = updated_threads
        .iter()
        .map(|rec| (&rec.thread_id, rec))
        .collect();
    let staged_etag_map: HashMap<&ThreadId, &Etag> = staged_pages
        .iter()
        .map(|(tid, page)| (tid, &page.etag))
        .collect();
    let mut entries = Vec::with_capacity(threads.len() + updated_threads.len());
    for rec in threads
        .values()
        .filter(|rec| !updated_map.contains_key(&rec.thread_id))
        .chain(updated_map.values().copied())
    {
        let etag = staged_etag_map
            .get(&rec.thread_id)
            .copied()
            .or_else(|| thread_etags.get(&rec.thread_id))
            .cloned()
            .unwrap_or_else(|| empty_etag.clone());
        let summary = rec.to_summary(env_id, etag);
        entries.push(MentionIndexEntry {
            summary,
            bot_profile: rec.bot_profile().map(str::to_owned),
            pinned: rec.pinned,
            settled: rec.settled,
        });
    }
    entries.sort_by(|a, b| {
        (
            bucket_rank(a.summary.bucket),
            Reverse(a.summary.last_seq),
            a.summary.thread_ref.thread_id.as_str(),
        )
            .cmp(&(
                bucket_rank(b.summary.bucket),
                Reverse(b.summary.last_seq),
                b.summary.thread_ref.thread_id.as_str(),
            ))
    });
    let summaries: Vec<ThreadSummary> = entries.iter().map(|e| e.summary.clone()).collect();
    let payload = PrebuiltPayload::build(&summaries)?;
    Ok(CatalogState {
        summaries,
        payload,
        mention_index: entries,
    })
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

#[cfg(test)]
mod tests;
