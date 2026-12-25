use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use nacson_proto::{
    DispatchId, EnvironmentId, Etag, GlobalThreadRef, MAX_EVENTS_PER_PAGE, ProjectId, Provenance,
    RunId, SeqCursor, ShelfBucket, ThreadId, ThreadKind, ThreadKindTag, ThreadSummary,
    TimelineEvent, TimelineEventBody, TimelinePage, TriggerSource, WorkerMail,
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::shelf::{compute_shelf_bucket, extract_mentions};
use crate::snapshot::{PrebuiltPayload, SnapshotError};

const DELTA_CHANNEL_CAPACITY: usize = 1024;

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
    fn bucket(&self) -> ShelfBucket {
        compute_shelf_bucket(
            self.pinned,
            !self.open_gates.is_empty(),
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
        // execute_batch discards the row returned by PRAGMA journal_mode = WAL.
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA foreign_keys = ON;
             PRAGMA synchronous = NORMAL;

             CREATE TABLE IF NOT EXISTS threads (
                 thread_id       TEXT PRIMARY KEY,
                 title           TEXT NOT NULL,
                 kind_json       TEXT NOT NULL,
                 provenance_json TEXT,
                 pinned          INTEGER NOT NULL DEFAULT 0,
                 active_run_id   TEXT,
                 snoozed         INTEGER NOT NULL DEFAULT 0,
                 settled         INTEGER NOT NULL DEFAULT 0,
                 unread_result   INTEGER NOT NULL DEFAULT 0,
                 failed          INTEGER NOT NULL DEFAULT 0,
                 diff_added      INTEGER,
                 diff_removed    INTEGER,
                 mail_count      INTEGER NOT NULL DEFAULT 0,
                 last_seq        INTEGER NOT NULL DEFAULT 0
             );

             CREATE TABLE IF NOT EXISTS gates (
                 thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
                 gate_id   TEXT NOT NULL,
                 question  TEXT NOT NULL,
                 PRIMARY KEY (thread_id, gate_id)
             );

             CREATE TABLE IF NOT EXISTS events (
                 seq          INTEGER PRIMARY KEY AUTOINCREMENT,
                 thread_id    TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
                 timestamp_ms INTEGER NOT NULL,
                 body_json    TEXT NOT NULL
             );

             CREATE INDEX IF NOT EXISTS idx_events_thread_seq ON events(thread_id, seq DESC);

             CREATE TABLE IF NOT EXISTS prompt_mentions (
                 seq           INTEGER PRIMARY KEY REFERENCES events(seq) ON DELETE CASCADE,
                 mentions_json TEXT NOT NULL
             );",
        )?;

        let threads = load_threads(&conn)?;
        let mut tail_map = HashMap::with_capacity(threads.len());
        let mut thread_etags = HashMap::with_capacity(threads.len());
        for thread_id in threads.keys() {
            let page = load_history_page(&conn, &env_id, thread_id, None)?;
            thread_etags.insert(thread_id.clone(), page.etag.clone());
            tail_map.insert(thread_id.clone(), page);
        }
        let catalog_state = build_catalog_state(&env_id, &threads, &thread_etags)?;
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
        let mut pending_events = Vec::new();
        let mut updated_threads: Vec<ThreadRecord> = Vec::new();
        let mut touched_pages: Vec<ThreadId> = Vec::new();

        let tx = conn.transaction()?;
        let final_seq = match cmd {
            CoreCommand::CreateThread {
                thread_id,
                title,
                kind,
                provenance,
                pinned,
            } => {
                if threads.contains_key(&thread_id) {
                    return Err(CoreError::ThreadAlreadyExists(thread_id));
                }
                let mut rec = ThreadRecord {
                    thread_id: thread_id.clone(),
                    title: title.clone(),
                    kind: kind.clone(),
                    provenance: provenance.clone(),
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
                };
                insert_thread(&tx, &rec)?;
                let seq = append_event(
                    &tx,
                    &self.env_id,
                    &thread_id,
                    TimelineEventBody::ThreadCreated {
                        title,
                        kind,
                        provenance,
                    },
                    &mut pending_events,
                )?;
                rec.last_seq = seq;
                update_thread(&tx, &rec)?;
                touched_pages.push(thread_id);
                updated_threads.push(rec);
                seq
            }
            CoreCommand::AppendPrompt {
                thread_id,
                text,
                trigger_source,
            } => {
                let mut rec = get_thread_cloned(threads, &thread_id)?;
                let prev_bucket = rec.bucket();
                let resolved = mention_snapshot
                    .as_deref()
                    .map(|state| resolve_mentions_in_index(&text, &state.mention_index))
                    .unwrap_or_default();

                let prompt_seq = append_event(
                    &tx,
                    &self.env_id,
                    &thread_id,
                    TimelineEventBody::PromptAppended {
                        text,
                        trigger_source,
                    },
                    &mut pending_events,
                )?;
                if !resolved.is_empty() {
                    tx.execute(
                        "INSERT INTO prompt_mentions (seq, mentions_json) VALUES (?1, ?2)",
                        params![seq_to_i64(prompt_seq)?, serde_json::to_string(&resolved)?],
                    )?;
                }

                rec.unread_result = false;
                rec.failed = false;
                let mut last_seq = prompt_seq;
                let new_bucket = rec.bucket();
                if new_bucket != prev_bucket {
                    last_seq = append_event(
                        &tx,
                        &self.env_id,
                        &thread_id,
                        TimelineEventBody::BucketChanged { bucket: new_bucket },
                        &mut pending_events,
                    )?;
                }
                rec.last_seq = last_seq;
                update_thread(&tx, &rec)?;
                touched_pages.push(thread_id);
                updated_threads.push(rec);
                prompt_seq
            }
            CoreCommand::SetActiveRun { thread_id, run_id } => {
                let mut rec = get_thread_cloned(threads, &thread_id)?;
                let prev_bucket = rec.bucket();
                rec.active_run_id = run_id.clone();
                if run_id.is_some() {
                    rec.settled = false;
                    rec.snoozed = false;
                    rec.unread_result = false;
                    rec.failed = false;
                }
                let mut last_seq = append_event(
                    &tx,
                    &self.env_id,
                    &thread_id,
                    TimelineEventBody::ActiveRunChanged { run_id },
                    &mut pending_events,
                )?;
                let new_bucket = rec.bucket();
                if new_bucket != prev_bucket {
                    last_seq = append_event(
                        &tx,
                        &self.env_id,
                        &thread_id,
                        TimelineEventBody::BucketChanged { bucket: new_bucket },
                        &mut pending_events,
                    )?;
                }
                rec.last_seq = last_seq;
                update_thread(&tx, &rec)?;
                touched_pages.push(thread_id);
                updated_threads.push(rec);
                last_seq
            }
            CoreCommand::RequestGate {
                thread_id,
                gate_id,
                question,
            } => {
                let mut rec = get_thread_cloned(threads, &thread_id)?;
                let prev_bucket = rec.bucket();
                rec.open_gates.insert(gate_id.clone(), question.clone());
                rec.settled = false;
                upsert_gate(&tx, &thread_id, &gate_id, &question)?;
                let mut last_seq = append_event(
                    &tx,
                    &self.env_id,
                    &thread_id,
                    TimelineEventBody::GateRequested { gate_id, question },
                    &mut pending_events,
                )?;
                let new_bucket = rec.bucket();
                if new_bucket != prev_bucket {
                    last_seq = append_event(
                        &tx,
                        &self.env_id,
                        &thread_id,
                        TimelineEventBody::BucketChanged { bucket: new_bucket },
                        &mut pending_events,
                    )?;
                }
                rec.last_seq = last_seq;
                update_thread(&tx, &rec)?;
                touched_pages.push(thread_id);
                updated_threads.push(rec);
                last_seq
            }
            CoreCommand::ResolveGate {
                thread_id,
                gate_id,
                approved,
                answer,
            } => {
                let mut rec = get_thread_cloned(threads, &thread_id)?;
                if rec.open_gates.remove(&gate_id).is_none() {
                    return Err(CoreError::GateNotFound { thread_id, gate_id });
                }
                let prev_bucket = rec.bucket_with_gate_count(rec.open_gates.len() + 1);
                delete_gate(&tx, &thread_id, &gate_id)?;
                let mut last_seq = append_event(
                    &tx,
                    &self.env_id,
                    &thread_id,
                    TimelineEventBody::GateResolved {
                        gate_id,
                        approved,
                        answer,
                    },
                    &mut pending_events,
                )?;
                let new_bucket = rec.bucket();
                if new_bucket != prev_bucket {
                    last_seq = append_event(
                        &tx,
                        &self.env_id,
                        &thread_id,
                        TimelineEventBody::BucketChanged { bucket: new_bucket },
                        &mut pending_events,
                    )?;
                }
                rec.last_seq = last_seq;
                update_thread(&tx, &rec)?;
                touched_pages.push(thread_id);
                updated_threads.push(rec);
                last_seq
            }
            CoreCommand::DeliverWorkerMail { mail } => {
                let child_ref = mail_child(&mail);
                if child_ref.environment_id != self.env_id {
                    return Err(CoreError::ThreadNotFound(child_ref.thread_id.clone()));
                }
                let child_id = child_ref.thread_id.clone();
                let mut child_rec = get_thread_cloned(threads, &child_id)?;
                let prev_bucket = child_rec.bucket();
                let had_active_run = child_rec.active_run_id.is_some();
                let mut last_seq = None;

                match &mail {
                    WorkerMail::WorkerDone {
                        diff_added,
                        diff_removed,
                        ..
                    } => {
                        child_rec.active_run_id = None;
                        child_rec.unread_result = true;
                        child_rec.failed = false;
                        child_rec.settled = false;
                        child_rec.diff_added = Some(*diff_added);
                        child_rec.diff_removed = Some(*diff_removed);
                    }
                    WorkerMail::WorkerFailed { .. } => {
                        child_rec.active_run_id = None;
                        child_rec.failed = true;
                        child_rec.unread_result = true;
                        child_rec.settled = false;
                    }
                    WorkerMail::DecisionGateRequested {
                        gate_id, question, ..
                    } => {
                        child_rec
                            .open_gates
                            .insert(gate_id.clone(), question.clone());
                        child_rec.settled = false;
                        upsert_gate(&tx, &child_id, gate_id, question)?;
                        last_seq = Some(append_event(
                            &tx,
                            &self.env_id,
                            &child_id,
                            TimelineEventBody::GateRequested {
                                gate_id: gate_id.clone(),
                                question: question.clone(),
                            },
                            &mut pending_events,
                        )?);
                    }
                }

                if had_active_run && child_rec.active_run_id.is_none() {
                    last_seq = Some(append_event(
                        &tx,
                        &self.env_id,
                        &child_id,
                        TimelineEventBody::ActiveRunChanged { run_id: None },
                        &mut pending_events,
                    )?);
                }
                let new_bucket = child_rec.bucket();
                if new_bucket != prev_bucket {
                    last_seq = Some(append_event(
                        &tx,
                        &self.env_id,
                        &child_id,
                        TimelineEventBody::BucketChanged { bucket: new_bucket },
                        &mut pending_events,
                    )?);
                }

                let local_parent_id = child_rec
                    .provenance
                    .as_ref()
                    .filter(|p| p.parent_thread.environment_id == self.env_id)
                    .map(|p| p.parent_thread.thread_id.clone())
                    .filter(|pid| threads.contains_key(pid));

                if let Some(parent_id) = local_parent_id {
                    if parent_id == child_id {
                        child_rec.mail_count += 1;
                        let mail_seq = append_event(
                            &tx,
                            &self.env_id,
                            &child_id,
                            TimelineEventBody::WorkerMailReceived { mail },
                            &mut pending_events,
                        )?;
                        child_rec.last_seq = mail_seq;
                        update_thread(&tx, &child_rec)?;
                        touched_pages.push(child_id);
                        updated_threads.push(child_rec);
                        mail_seq
                    } else {
                        if let Some(seq) = last_seq {
                            child_rec.last_seq = seq;
                        }
                        update_thread(&tx, &child_rec)?;
                        if last_seq.is_some() {
                            touched_pages.push(child_id.clone());
                        }
                        updated_threads.push(child_rec);

                        let mut parent_rec = get_thread_cloned(threads, &parent_id)?;
                        parent_rec.mail_count += 1;
                        let mail_seq = append_event(
                            &tx,
                            &self.env_id,
                            &parent_id,
                            TimelineEventBody::WorkerMailReceived { mail },
                            &mut pending_events,
                        )?;
                        parent_rec.last_seq = mail_seq;
                        update_thread(&tx, &parent_rec)?;
                        touched_pages.push(parent_id);
                        updated_threads.push(parent_rec);
                        mail_seq
                    }
                } else {
                    let seq = match last_seq {
                        Some(seq) => seq,
                        None => append_event(
                            &tx,
                            &self.env_id,
                            &child_id,
                            TimelineEventBody::WorkerMailReceived { mail },
                            &mut pending_events,
                        )?,
                    };
                    child_rec.last_seq = seq;
                    update_thread(&tx, &child_rec)?;
                    touched_pages.push(child_id);
                    updated_threads.push(child_rec);
                    seq
                }
            }
            CoreCommand::RecordTokenUsage {
                thread_id,
                tokens_used,
            } => {
                let mut old_rec = get_thread_cloned(threads, &thread_id)?;
                let (profile, driver, handoff_at_tokens) = match &mut old_rec.kind {
                    ThreadKind::BotSession {
                        profile,
                        driver,
                        tokens_used: stored_tokens,
                        handoff_at_tokens,
                    } => {
                        *stored_tokens = tokens_used;
                        (profile.clone(), driver.clone(), *handoff_at_tokens)
                    }
                    ThreadKind::WorktreeAgent { .. } | ThreadKind::BotGroupRoom { .. } => {
                        return Err(CoreError::InvalidState(format!(
                            "thread {thread_id} is not a BotSession"
                        )));
                    }
                };

                let usage_seq = append_event(
                    &tx,
                    &self.env_id,
                    &thread_id,
                    TimelineEventBody::TokenUsageRecorded { tokens_used },
                    &mut pending_events,
                )?;
                old_rec.last_seq = usage_seq;

                if tokens_used >= handoff_at_tokens && !old_rec.settled {
                    let successor_id = next_successor_id(threads, &profile, usage_seq);
                    let old_global = GlobalThreadRef::new(self.env_id.clone(), thread_id.clone());
                    let succ_global =
                        GlobalThreadRef::new(self.env_id.clone(), successor_id.clone());
                    let was_pinned = old_rec.pinned;
                    let prev_bucket = old_rec.bucket();

                    let mut active_children: Vec<ThreadRecord> = threads
                        .values()
                        .filter(|rec| {
                            rec.thread_id != thread_id
                                && !rec.settled
                                && rec
                                    .provenance
                                    .as_ref()
                                    .is_some_and(|p| p.parent_thread == old_global)
                        })
                        .cloned()
                        .collect();
                    active_children.sort_by(|a, b| a.thread_id.cmp(&b.thread_id));

                    old_rec.settled = true;
                    old_rec.pinned = false;
                    old_rec.active_run_id = None;
                    old_rec.snoozed = false;
                    old_rec.unread_result = false;
                    old_rec.failed = false;
                    old_rec.open_gates.clear();
                    delete_all_gates(&tx, &thread_id)?;

                    append_event(
                        &tx,
                        &self.env_id,
                        &thread_id,
                        TimelineEventBody::ThreadRotated {
                            successor: succ_global.clone(),
                        },
                        &mut pending_events,
                    )?;
                    if was_pinned {
                        append_event(
                            &tx,
                            &self.env_id,
                            &thread_id,
                            TimelineEventBody::PinnedChanged { pinned: false },
                            &mut pending_events,
                        )?;
                    }
                    if old_rec.bucket() != prev_bucket {
                        append_event(
                            &tx,
                            &self.env_id,
                            &thread_id,
                            TimelineEventBody::BucketChanged {
                                bucket: old_rec.bucket(),
                            },
                            &mut pending_events,
                        )?;
                    }
                    let old_last = append_event(
                        &tx,
                        &self.env_id,
                        &thread_id,
                        TimelineEventBody::Settled,
                        &mut pending_events,
                    )?;
                    old_rec.last_seq = old_last;
                    update_thread(&tx, &old_rec)?;

                    let succ_kind = ThreadKind::BotSession {
                        profile,
                        driver,
                        tokens_used: 0,
                        handoff_at_tokens,
                    };
                    let succ_prov = Some(Provenance {
                        parent_thread: old_global,
                        trigger_source: TriggerSource::Handoff,
                        root_dispatch_id: DispatchId::from(format!("handoff-{}", usage_seq.0)),
                    });
                    let mut succ_rec = ThreadRecord {
                        thread_id: successor_id.clone(),
                        title: old_rec.title.clone(),
                        kind: succ_kind.clone(),
                        provenance: succ_prov.clone(),
                        pinned: was_pinned,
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
                    };
                    insert_thread(&tx, &succ_rec)?;
                    append_event(
                        &tx,
                        &self.env_id,
                        &successor_id,
                        TimelineEventBody::ThreadCreated {
                            title: succ_rec.title.clone(),
                            kind: succ_kind,
                            provenance: succ_prov,
                        },
                        &mut pending_events,
                    )?;
                    let child_list: Vec<&str> = active_children
                        .iter()
                        .map(|c| c.thread_id.as_str())
                        .collect();
                    let handoff_seq = append_event(
                        &tx,
                        &self.env_id,
                        &successor_id,
                        TimelineEventBody::PromptAppended {
                            text: format!(
                                "handoff from {thread_id}; active children: [{}]",
                                child_list.join(", ")
                            ),
                            trigger_source: TriggerSource::Handoff,
                        },
                        &mut pending_events,
                    )?;
                    succ_rec.last_seq = handoff_seq;
                    update_thread(&tx, &succ_rec)?;

                    for mut child in active_children {
                        if let Some(prov) = &mut child.provenance {
                            prov.parent_thread = succ_global.clone();
                        }
                        update_thread(&tx, &child)?;
                        updated_threads.push(child);
                    }

                    touched_pages.push(thread_id);
                    touched_pages.push(successor_id);
                    updated_threads.push(old_rec);
                    updated_threads.push(succ_rec);
                    handoff_seq
                } else {
                    update_thread(&tx, &old_rec)?;
                    touched_pages.push(thread_id);
                    updated_threads.push(old_rec);
                    usage_seq
                }
            }
            CoreCommand::SetPinned { thread_id, pinned } => {
                let mut rec = get_thread_cloned(threads, &thread_id)?;
                let prev_bucket = rec.bucket();
                rec.pinned = pinned;
                if pinned {
                    rec.settled = false;
                }
                let mut last_seq = append_event(
                    &tx,
                    &self.env_id,
                    &thread_id,
                    TimelineEventBody::PinnedChanged { pinned },
                    &mut pending_events,
                )?;
                let new_bucket = rec.bucket();
                if new_bucket != prev_bucket {
                    last_seq = append_event(
                        &tx,
                        &self.env_id,
                        &thread_id,
                        TimelineEventBody::BucketChanged { bucket: new_bucket },
                        &mut pending_events,
                    )?;
                }
                rec.last_seq = last_seq;
                update_thread(&tx, &rec)?;
                touched_pages.push(thread_id);
                updated_threads.push(rec);
                last_seq
            }
            CoreCommand::SnoozeThread { thread_id, snoozed } => {
                let mut rec = get_thread_cloned(threads, &thread_id)?;
                let prev_bucket = rec.bucket();
                rec.snoozed = snoozed;
                let mut last_seq = append_event(
                    &tx,
                    &self.env_id,
                    &thread_id,
                    TimelineEventBody::SnoozedChanged { snoozed },
                    &mut pending_events,
                )?;
                let new_bucket = rec.bucket();
                if new_bucket != prev_bucket {
                    last_seq = append_event(
                        &tx,
                        &self.env_id,
                        &thread_id,
                        TimelineEventBody::BucketChanged { bucket: new_bucket },
                        &mut pending_events,
                    )?;
                }
                rec.last_seq = last_seq;
                update_thread(&tx, &rec)?;
                touched_pages.push(thread_id);
                updated_threads.push(rec);
                last_seq
            }
            CoreCommand::SettleThread { thread_id } => {
                let mut rec = get_thread_cloned(threads, &thread_id)?;
                let prev_bucket = rec.bucket();
                let was_pinned = rec.pinned;
                let had_active_run = rec.active_run_id.is_some();
                let was_snoozed = rec.snoozed;

                rec.settled = true;
                rec.pinned = false;
                rec.active_run_id = None;
                rec.snoozed = false;
                rec.unread_result = false;
                rec.failed = false;
                rec.open_gates.clear();
                delete_all_gates(&tx, &thread_id)?;

                if was_pinned {
                    append_event(
                        &tx,
                        &self.env_id,
                        &thread_id,
                        TimelineEventBody::PinnedChanged { pinned: false },
                        &mut pending_events,
                    )?;
                }
                if had_active_run {
                    append_event(
                        &tx,
                        &self.env_id,
                        &thread_id,
                        TimelineEventBody::ActiveRunChanged { run_id: None },
                        &mut pending_events,
                    )?;
                }
                if was_snoozed {
                    append_event(
                        &tx,
                        &self.env_id,
                        &thread_id,
                        TimelineEventBody::SnoozedChanged { snoozed: false },
                        &mut pending_events,
                    )?;
                }
                let new_bucket = rec.bucket();
                if new_bucket != prev_bucket {
                    append_event(
                        &tx,
                        &self.env_id,
                        &thread_id,
                        TimelineEventBody::BucketChanged { bucket: new_bucket },
                        &mut pending_events,
                    )?;
                }
                let settled_seq = append_event(
                    &tx,
                    &self.env_id,
                    &thread_id,
                    TimelineEventBody::Settled,
                    &mut pending_events,
                )?;
                rec.last_seq = settled_seq;
                update_thread(&tx, &rec)?;
                touched_pages.push(thread_id);
                updated_threads.push(rec);
                settled_seq
            }
        };

        tx.commit()?;

        for rec in updated_threads {
            threads.insert(rec.thread_id.clone(), rec);
        }

        if !touched_pages.is_empty() {
            let mut next_tail_map = (**self.tail_pages.load()).clone();
            for tid in touched_pages {
                let page = load_history_page(conn, &self.env_id, &tid, None)?;
                thread_etags.insert(tid.clone(), page.etag.clone());
                next_tail_map.insert(tid, page);
            }
            self.tail_pages.store(Arc::new(next_tail_map));
        }

        let catalog_state = build_catalog_state(&self.env_id, threads, thread_etags)?;
        self.catalog.store(Arc::new(catalog_state));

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
        load_history_page(&inner.conn, &self.env_id, thread_id, before_seq)
    }

    pub fn subscribe_deltas(
        &self,
        since: SeqCursor,
    ) -> (Vec<TimelineEvent>, broadcast::Receiver<TimelineEvent>) {
        // Subscribe while holding the store lock so replay and live broadcast share one cut.
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let rx = self.delta_tx.subscribe();
        let events = load_events_after(&inner.conn, &self.env_id, since).unwrap_or_default();
        (events, rx)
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

    pub fn summaries(&self) -> Vec<ThreadSummary> {
        self.catalog.load().summaries.clone()
    }

    pub fn prompt_mentions(&self, seq: SeqCursor) -> Result<Vec<MentionContext>, CoreError> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let raw: Option<String> = inner
            .conn
            .query_row(
                "SELECT mentions_json FROM prompt_mentions WHERE seq = ?1",
                params![seq_to_i64(seq)?],
                |row| row.get(0),
            )
            .optional()?;
        match raw {
            Some(json) => Ok(serde_json::from_str(&json)?),
            None => Ok(Vec::new()),
        }
    }

    pub fn resolve_mentions(&self, text: &str) -> Vec<MentionContext> {
        let catalog = self.catalog.load();
        resolve_mentions_in_index(text, &catalog.mention_index)
    }
}

impl ThreadRecord {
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
}

fn get_thread_cloned(
    threads: &HashMap<ThreadId, ThreadRecord>,
    thread_id: &ThreadId,
) -> Result<ThreadRecord, CoreError> {
    threads
        .get(thread_id)
        .cloned()
        .ok_or_else(|| CoreError::ThreadNotFound(thread_id.clone()))
}

fn mail_child(mail: &WorkerMail) -> &GlobalThreadRef {
    match mail {
        WorkerMail::WorkerDone { child, .. }
        | WorkerMail::WorkerFailed { child, .. }
        | WorkerMail::DecisionGateRequested { child, .. } => child,
    }
}

fn next_successor_id(
    threads: &HashMap<ThreadId, ThreadRecord>,
    profile: &str,
    seq: SeqCursor,
) -> ThreadId {
    let base = format!("bot-{profile}-h{}", seq.0);
    let candidate = ThreadId::from(base.as_str());
    if !threads.contains_key(&candidate) {
        return candidate;
    }
    let mut attempt = 1u64;
    loop {
        let next = ThreadId::from(format!("{base}-{attempt}"));
        if !threads.contains_key(&next) {
            return next;
        }
        attempt += 1;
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
) -> Result<CatalogState, CoreError> {
    let empty_etag = Etag::from_hash_hex(blake3::hash(b"").to_hex().as_str());
    let mut entries = Vec::with_capacity(threads.len());
    for rec in threads.values() {
        let etag = thread_etags
            .get(&rec.thread_id)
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

fn load_threads(conn: &Connection) -> Result<HashMap<ThreadId, ThreadRecord>, CoreError> {
    let mut stmt = conn.prepare(
        "SELECT thread_id, title, kind_json, provenance_json, pinned, active_run_id,
                snoozed, settled, unread_result, failed, diff_added, diff_removed,
                mail_count, last_seq
         FROM threads",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, Option<String>>(3)?,
            row.get::<_, i64>(4)?,
            row.get::<_, Option<String>>(5)?,
            row.get::<_, i64>(6)?,
            row.get::<_, i64>(7)?,
            row.get::<_, i64>(8)?,
            row.get::<_, i64>(9)?,
            row.get::<_, Option<u32>>(10)?,
            row.get::<_, Option<u32>>(11)?,
            row.get::<_, i64>(12)?,
            row.get::<_, i64>(13)?,
        ))
    })?;

    let mut threads = HashMap::new();
    for row in rows {
        let (
            thread_id,
            title,
            kind_json,
            provenance_json,
            pinned,
            active_run_id,
            snoozed,
            settled,
            unread_result,
            failed,
            diff_added,
            diff_removed,
            mail_count,
            last_seq,
        ) = row?;
        let tid = ThreadId::from(thread_id);
        let kind: ThreadKind = serde_json::from_str(&kind_json)?;
        let provenance: Option<Provenance> = provenance_json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()?;
        threads.insert(
            tid.clone(),
            ThreadRecord {
                thread_id: tid,
                title,
                kind,
                provenance,
                pinned: pinned != 0,
                active_run_id: active_run_id.map(RunId::from),
                snoozed: snoozed != 0,
                settled: settled != 0,
                unread_result: unread_result != 0,
                failed: failed != 0,
                diff_added,
                diff_removed,
                mail_count: usize::try_from(mail_count).unwrap_or(0),
                last_seq: SeqCursor(u64::try_from(last_seq).unwrap_or(0)),
                open_gates: BTreeMap::new(),
            },
        );
    }

    let mut gate_stmt = conn.prepare("SELECT thread_id, gate_id, question FROM gates")?;
    let gate_rows = gate_stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
        ))
    })?;
    for gate_row in gate_rows {
        let (thread_id, gate_id, question) = gate_row?;
        if let Some(rec) = threads.get_mut(&ThreadId::from(thread_id)) {
            rec.open_gates.insert(gate_id, question);
        }
    }

    Ok(threads)
}

fn load_history_page(
    conn: &Connection,
    env_id: &EnvironmentId,
    thread_id: &ThreadId,
    before_seq: Option<SeqCursor>,
) -> Result<Arc<PrebuiltPayload>, CoreError> {
    let limit = i64::try_from(MAX_EVENTS_PER_PAGE + 1).unwrap_or(101);
    let mut raw_rows: Vec<(i64, i64, String)> = match before_seq {
        Some(cursor) => {
            let mut stmt = conn.prepare(
                "SELECT seq, timestamp_ms, body_json
                 FROM events
                 WHERE thread_id = ?1 AND seq < ?2
                 ORDER BY seq DESC
                 LIMIT ?3",
            )?;
            let mapped = stmt.query_map(params![thread_id.as_str(), seq_to_i64(cursor)?, limit], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?;
            mapped.collect::<Result<Vec<_>, _>>()?
        }
        None => {
            let mut stmt = conn.prepare(
                "SELECT seq, timestamp_ms, body_json
                 FROM events
                 WHERE thread_id = ?1
                 ORDER BY seq DESC
                 LIMIT ?2",
            )?;
            let mapped = stmt.query_map(params![thread_id.as_str(), limit], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?;
            mapped.collect::<Result<Vec<_>, _>>()?
        }
    };

    let has_older = raw_rows.len() > MAX_EVENTS_PER_PAGE;
    if has_older {
        raw_rows.truncate(MAX_EVENTS_PER_PAGE);
    }
    raw_rows.reverse();

    let thread_ref = GlobalThreadRef::new(env_id.clone(), thread_id.clone());
    let mut events = Vec::with_capacity(raw_rows.len());
    for (seq, timestamp_ms, body_json) in raw_rows {
        events.push(TimelineEvent {
            seq: SeqCursor(u64::try_from(seq).unwrap_or(0)),
            thread_ref: thread_ref.clone(),
            timestamp_ms,
            body: serde_json::from_str(&body_json)?,
        });
    }
    let next_before_seq = if has_older {
        events.first().map(|event| event.seq)
    } else {
        None
    };

    let mut hasher = blake3::Hasher::new();
    hasher.update(thread_id.as_str().as_bytes());
    hasher.update(b"\0");
    if let Some(cursor) = next_before_seq {
        hasher.update(&cursor.0.to_le_bytes());
    }
    hasher.update(b"\0");
    hasher.update(&serde_json::to_vec(&events)?);
    let history_etag = Etag::from_hash_hex(hasher.finalize().to_hex().as_str());

    let page = TimelinePage {
        thread_ref,
        events,
        next_before_seq,
        history_etag,
    };
    Ok(PrebuiltPayload::build(&page)?)
}

fn load_events_after(
    conn: &Connection,
    env_id: &EnvironmentId,
    since: SeqCursor,
) -> Result<Vec<TimelineEvent>, CoreError> {
    let mut stmt = conn.prepare(
        "SELECT seq, thread_id, timestamp_ms, body_json
         FROM events
         WHERE seq > ?1
         ORDER BY seq ASC",
    )?;
    let rows = stmt.query_map(params![seq_to_i64(since)?], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, i64>(2)?,
            row.get::<_, String>(3)?,
        ))
    })?;
    let mut events = Vec::new();
    for row in rows {
        let (seq, thread_id, timestamp_ms, body_json) = row?;
        events.push(TimelineEvent {
            seq: SeqCursor(u64::try_from(seq).unwrap_or(0)),
            thread_ref: GlobalThreadRef::new(env_id.clone(), ThreadId::from(thread_id)),
            timestamp_ms,
            body: serde_json::from_str(&body_json)?,
        });
    }
    Ok(events)
}

fn insert_thread(tx: &Transaction<'_>, rec: &ThreadRecord) -> Result<(), CoreError> {
    let kind_json = serde_json::to_string(&rec.kind)?;
    let prov_json = rec
        .provenance
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    tx.execute(
        "INSERT INTO threads (
            thread_id, title, kind_json, provenance_json, pinned, active_run_id,
            snoozed, settled, unread_result, failed, diff_added, diff_removed,
            mail_count, last_seq
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
        params![
            rec.thread_id.as_str(),
            rec.title,
            kind_json,
            prov_json,
            i64::from(rec.pinned),
            rec.active_run_id.as_ref().map(RunId::as_str),
            i64::from(rec.snoozed),
            i64::from(rec.settled),
            i64::from(rec.unread_result),
            i64::from(rec.failed),
            rec.diff_added,
            rec.diff_removed,
            i64::try_from(rec.mail_count).unwrap_or(i64::MAX),
            seq_to_i64(rec.last_seq)?,
        ],
    )?;
    Ok(())
}

fn update_thread(tx: &Transaction<'_>, rec: &ThreadRecord) -> Result<(), CoreError> {
    let kind_json = serde_json::to_string(&rec.kind)?;
    let prov_json = rec
        .provenance
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    tx.execute(
        "UPDATE threads SET
            title = ?2,
            kind_json = ?3,
            provenance_json = ?4,
            pinned = ?5,
            active_run_id = ?6,
            snoozed = ?7,
            settled = ?8,
            unread_result = ?9,
            failed = ?10,
            diff_added = ?11,
            diff_removed = ?12,
            mail_count = ?13,
            last_seq = ?14
         WHERE thread_id = ?1",
        params![
            rec.thread_id.as_str(),
            rec.title,
            kind_json,
            prov_json,
            i64::from(rec.pinned),
            rec.active_run_id.as_ref().map(RunId::as_str),
            i64::from(rec.snoozed),
            i64::from(rec.settled),
            i64::from(rec.unread_result),
            i64::from(rec.failed),
            rec.diff_added,
            rec.diff_removed,
            i64::try_from(rec.mail_count).unwrap_or(i64::MAX),
            seq_to_i64(rec.last_seq)?,
        ],
    )?;
    Ok(())
}

fn upsert_gate(
    tx: &Transaction<'_>,
    thread_id: &ThreadId,
    gate_id: &str,
    question: &str,
) -> Result<(), CoreError> {
    tx.execute(
        "INSERT INTO gates (thread_id, gate_id, question)
         VALUES (?1, ?2, ?3)
         ON CONFLICT(thread_id, gate_id) DO UPDATE SET question = excluded.question",
        params![thread_id.as_str(), gate_id, question],
    )?;
    Ok(())
}

fn delete_gate(tx: &Transaction<'_>, thread_id: &ThreadId, gate_id: &str) -> Result<(), CoreError> {
    tx.execute(
        "DELETE FROM gates WHERE thread_id = ?1 AND gate_id = ?2",
        params![thread_id.as_str(), gate_id],
    )?;
    Ok(())
}

fn delete_all_gates(tx: &Transaction<'_>, thread_id: &ThreadId) -> Result<(), CoreError> {
    tx.execute(
        "DELETE FROM gates WHERE thread_id = ?1",
        params![thread_id.as_str()],
    )?;
    Ok(())
}

fn append_event(
    tx: &Transaction<'_>,
    env_id: &EnvironmentId,
    thread_id: &ThreadId,
    body: TimelineEventBody,
    pending_events: &mut Vec<TimelineEvent>,
) -> Result<SeqCursor, CoreError> {
    let timestamp_ms = now_ms();
    let body_json = serde_json::to_string(&body)?;
    tx.execute(
        "INSERT INTO events (thread_id, timestamp_ms, body_json) VALUES (?1, ?2, ?3)",
        params![thread_id.as_str(), timestamp_ms, body_json],
    )?;
    let raw_seq = tx.last_insert_rowid();
    let seq = SeqCursor(
        u64::try_from(raw_seq)
            .map_err(|_| CoreError::InvalidState(format!("negative sqlite rowid: {raw_seq}")))?,
    );
    pending_events.push(TimelineEvent {
        seq,
        thread_ref: GlobalThreadRef::new(env_id.clone(), thread_id.clone()),
        timestamp_ms,
        body,
    });
    Ok(seq)
}

fn seq_to_i64(seq: SeqCursor) -> Result<i64, CoreError> {
    i64::try_from(seq.0)
        .map_err(|_| CoreError::InvalidState(format!("sequence cursor out of i64 range: {}", seq.0)))
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::PayloadSelection;
    use nacson_proto::DriverKind;
    use tempfile::tempdir;

    fn bot_kind(profile: &str, handoff_at_tokens: u64) -> ThreadKind {
        ThreadKind::BotSession {
            profile: profile.into(),
            driver: DriverKind::ClaudeStreamJson {
                binary: "claude".into(),
            },
            tokens_used: 0,
            handoff_at_tokens,
        }
    }

    fn worktree_kind(dir: &Path, branch: &str) -> ThreadKind {
        ThreadKind::WorktreeAgent {
            project_id: ProjectId::from("nac-son"),
            branch: branch.into(),
            worktree_path: dir.join(branch.replace('/', "-")),
            driver: DriverKind::Acp {
                binary: "agy".into(),
                args: vec!["acp".into()],
            },
        }
    }

    fn decode_page(payload: &PrebuiltPayload) -> TimelinePage {
        postcard::from_bytes(&payload.postcard_bytes).unwrap()
    }

    #[test]
    fn worker_progress_stays_quiet_until_worker_done_and_handoff_rewires_active_children() {
        let dir = tempdir().unwrap();
        let store = StateStore::open(&dir.path().join("state.db"), EnvironmentId::local()).unwrap();
        let bot_id = ThreadId::from("bot-poteto");
        store
            .apply(CoreCommand::CreateThread {
                thread_id: bot_id.clone(),
                title: "@poteto".into(),
                kind: ThreadKind::BotSession {
                    profile: "poteto".into(),
                    driver: DriverKind::ClaudeStreamJson {
                        binary: "claude".into(),
                    },
                    tokens_used: 0,
                    handoff_at_tokens: 120_000,
                },
                provenance: None,
                pinned: true,
            })
            .unwrap();

        let child_id = ThreadId::from("wt-1");
        store
            .apply(CoreCommand::CreateThread {
                thread_id: child_id.clone(),
                title: "feat/lock".into(),
                kind: ThreadKind::WorktreeAgent {
                    project_id: ProjectId::from("nac-son"),
                    branch: "feat/lock".into(),
                    worktree_path: dir.path().join("wt-1"),
                    driver: DriverKind::Acp {
                        binary: "agy".into(),
                        args: vec!["acp".into()],
                    },
                },
                provenance: Some(Provenance {
                    parent_thread: GlobalThreadRef::new(EnvironmentId::local(), bot_id.clone()),
                    trigger_source: TriggerSource::EditorSessionBridge,
                    root_dispatch_id: DispatchId::from("dp-1"),
                }),
                pinned: false,
            })
            .unwrap();
        store
            .apply(CoreCommand::SetActiveRun {
                thread_id: child_id.clone(),
                run_id: Some(RunId::from("r1")),
            })
            .unwrap();
        assert_eq!(store.thread_bucket(&child_id).unwrap(), ShelfBucket::Working);

        store
            .apply(CoreCommand::RecordTokenUsage {
                thread_id: bot_id.clone(),
                tokens_used: 125_000,
            })
            .unwrap();
        assert_eq!(store.thread_bucket(&bot_id).unwrap(), ShelfBucket::Settled);
        let successor_id = store.active_pinned_bot("poteto").unwrap();
        assert_ne!(successor_id, bot_id);

        store
            .apply(CoreCommand::DeliverWorkerMail {
                mail: WorkerMail::WorkerDone {
                    child: GlobalThreadRef::new(EnvironmentId::local(), child_id.clone()),
                    diff_added: 42,
                    diff_removed: 8,
                    summary: "tests green".into(),
                },
            })
            .unwrap();
        assert_eq!(
            store.thread_bucket(&child_id).unwrap(),
            ShelfBucket::ActiveNeedsAttention
        );
        assert_eq!(store.mail_count(&successor_id).unwrap(), 1);
    }

    #[test]
    fn handoff_rotation_leaves_settled_children_on_predecessor_and_logs_active_children() {
        let dir = tempdir().unwrap();
        let store = StateStore::open(&dir.path().join("state.db"), EnvironmentId::local()).unwrap();
        let bot_id = ThreadId::from("bot-poteto");
        store
            .apply(CoreCommand::CreateThread {
                thread_id: bot_id.clone(),
                title: "@poteto".into(),
                kind: bot_kind("poteto", 120_000),
                provenance: None,
                pinned: true,
            })
            .unwrap();

        let settled_child = ThreadId::from("wt-settled");
        let active_child = ThreadId::from("wt-active");
        for (id, branch) in [(&settled_child, "feat/old"), (&active_child, "feat/live")] {
            store
                .apply(CoreCommand::CreateThread {
                    thread_id: id.clone(),
                    title: branch.into(),
                    kind: worktree_kind(dir.path(), branch),
                    provenance: Some(Provenance {
                        parent_thread: GlobalThreadRef::new(EnvironmentId::local(), bot_id.clone()),
                        trigger_source: TriggerSource::EditorSessionBridge,
                        root_dispatch_id: DispatchId::from("dp-2"),
                    }),
                    pinned: false,
                })
                .unwrap();
        }
        store
            .apply(CoreCommand::SettleThread {
                thread_id: settled_child.clone(),
            })
            .unwrap();
        store
            .apply(CoreCommand::SetActiveRun {
                thread_id: active_child.clone(),
                run_id: Some(RunId::from("run-live")),
            })
            .unwrap();

        store
            .apply(CoreCommand::RecordTokenUsage {
                thread_id: bot_id.clone(),
                tokens_used: 120_000,
            })
            .unwrap();
        let successor_id = store.active_pinned_bot("poteto").unwrap();

        let summaries = store.summaries();
        let settled_summary = summaries
            .iter()
            .find(|s| s.thread_ref.thread_id == settled_child)
            .unwrap();
        let active_summary = summaries
            .iter()
            .find(|s| s.thread_ref.thread_id == active_child)
            .unwrap();
        assert_eq!(
            settled_summary.parent_thread,
            Some(GlobalThreadRef::new(EnvironmentId::local(), bot_id.clone()))
        );
        assert_eq!(
            active_summary.parent_thread,
            Some(GlobalThreadRef::new(
                EnvironmentId::local(),
                successor_id.clone()
            ))
        );

        let succ_page = decode_page(&store.history_page_snapshot(&successor_id, None).unwrap());
        let handoff_event = succ_page
            .events
            .iter()
            .find_map(|e| match &e.body {
                TimelineEventBody::PromptAppended {
                    text,
                    trigger_source: TriggerSource::Handoff,
                } => Some(text.as_str()),
                _ => None,
            })
            .expect("successor carries handoff summary event");
        assert!(handoff_event.contains("wt-active"));
        assert!(!handoff_event.contains("wt-settled"));

        store
            .apply(CoreCommand::RecordTokenUsage {
                thread_id: bot_id.clone(),
                tokens_used: 130_000,
            })
            .unwrap();
        assert_eq!(store.active_pinned_bot("poteto").unwrap(), successor_id);
        let poteto_count = store
            .summaries()
            .iter()
            .filter(|s| s.title == "@poteto")
            .count();
        assert_eq!(poteto_count, 2);
    }

    #[test]
    fn history_page_snapshot_paginates_at_100_events_newest_tail_first() {
        let dir = tempdir().unwrap();
        let store = StateStore::open(&dir.path().join("state.db"), EnvironmentId::local()).unwrap();
        let thread_id = ThreadId::from("wt-page");
        store
            .apply(CoreCommand::CreateThread {
                thread_id: thread_id.clone(),
                title: "feat/pagination".into(),
                kind: worktree_kind(dir.path(), "feat/pagination"),
                provenance: None,
                pinned: false,
            })
            .unwrap();

        for i in 2..=100u64 {
            store
                .apply(CoreCommand::AppendPrompt {
                    thread_id: thread_id.clone(),
                    text: format!("msg {i}"),
                    trigger_source: TriggerSource::Operator,
                })
                .unwrap();
        }
        let exact_100 = decode_page(&store.history_page_snapshot(&thread_id, None).unwrap());
        assert_eq!(exact_100.events.len(), MAX_EVENTS_PER_PAGE);
        assert_eq!(exact_100.events.first().unwrap().seq, SeqCursor(1));
        assert_eq!(exact_100.events.last().unwrap().seq, SeqCursor(100));
        assert_eq!(exact_100.next_before_seq, None);

        store
            .apply(CoreCommand::AppendPrompt {
                thread_id: thread_id.clone(),
                text: "msg 101".into(),
                trigger_source: TriggerSource::Operator,
            })
            .unwrap();
        let page_101 = decode_page(&store.history_page_snapshot(&thread_id, None).unwrap());
        assert_eq!(page_101.events.len(), MAX_EVENTS_PER_PAGE);
        assert_eq!(page_101.events.first().unwrap().seq, SeqCursor(2));
        assert_eq!(page_101.events.last().unwrap().seq, SeqCursor(101));
        assert_eq!(page_101.next_before_seq, Some(SeqCursor(2)));

        for i in 102..=205u64 {
            store
                .apply(CoreCommand::AppendPrompt {
                    thread_id: thread_id.clone(),
                    text: format!("msg {i}"),
                    trigger_source: TriggerSource::Operator,
                })
                .unwrap();
        }

        let tail_first = store.history_page_snapshot(&thread_id, None).unwrap();
        let tail_second = store.history_page_snapshot(&thread_id, None).unwrap();
        assert!(Arc::ptr_eq(&tail_first, &tail_second));

        let summary = store
            .summaries()
            .into_iter()
            .find(|s| s.thread_ref.thread_id == thread_id)
            .unwrap();
        assert_eq!(
            tail_first.select(Some(summary.history_etag.as_str()), Some("zstd"), false),
            PayloadSelection::NotModified {
                etag: tail_first.etag.clone(),
            }
        );

        let tail_page = decode_page(&tail_first);
        assert_eq!(tail_page.events.len(), 100);
        assert_eq!(tail_page.events.first().unwrap().seq, SeqCursor(106));
        assert_eq!(tail_page.events.last().unwrap().seq, SeqCursor(205));
        assert_eq!(tail_page.next_before_seq, Some(SeqCursor(106)));

        let mid_page = decode_page(
            &store
                .history_page_snapshot(&thread_id, tail_page.next_before_seq)
                .unwrap(),
        );
        assert_eq!(mid_page.events.len(), 100);
        assert_eq!(mid_page.events.first().unwrap().seq, SeqCursor(6));
        assert_eq!(mid_page.events.last().unwrap().seq, SeqCursor(105));
        assert_eq!(mid_page.next_before_seq, Some(SeqCursor(6)));

        let head_page = decode_page(
            &store
                .history_page_snapshot(&thread_id, mid_page.next_before_seq)
                .unwrap(),
        );
        assert_eq!(head_page.events.len(), 5);
        assert_eq!(head_page.events.first().unwrap().seq, SeqCursor(1));
        assert_eq!(head_page.events.last().unwrap().seq, SeqCursor(5));
        assert_eq!(head_page.next_before_seq, None);

        let empty_page = decode_page(
            &store
                .history_page_snapshot(&thread_id, Some(SeqCursor(1)))
                .unwrap(),
        );
        assert!(empty_page.events.is_empty());
        assert_eq!(empty_page.next_before_seq, None);
    }

    #[test]
    fn append_prompt_resolves_thread_and_bot_mentions_against_summaries() {
        let dir = tempdir().unwrap();
        let store = StateStore::open(&dir.path().join("state.db"), EnvironmentId::local()).unwrap();
        let old_bot = ThreadId::from("bot-poteto");
        store
            .apply(CoreCommand::CreateThread {
                thread_id: old_bot.clone(),
                title: "@poteto".into(),
                kind: bot_kind("poteto", 100_000),
                provenance: None,
                pinned: true,
            })
            .unwrap();
        store
            .apply(CoreCommand::RecordTokenUsage {
                thread_id: old_bot.clone(),
                tokens_used: 100_000,
            })
            .unwrap();
        let active_bot = store.active_pinned_bot("poteto").unwrap();

        let child_id = ThreadId::from("wt-1");
        store
            .apply(CoreCommand::CreateThread {
                thread_id: child_id.clone(),
                title: "feat/lock".into(),
                kind: worktree_kind(dir.path(), "feat/lock"),
                provenance: Some(Provenance {
                    parent_thread: GlobalThreadRef::new(EnvironmentId::local(), active_bot.clone()),
                    trigger_source: TriggerSource::Operator,
                    root_dispatch_id: DispatchId::from("dp-m"),
                }),
                pinned: false,
            })
            .unwrap();
        store
            .apply(CoreCommand::DeliverWorkerMail {
                mail: WorkerMail::WorkerDone {
                    child: GlobalThreadRef::new(EnvironmentId::local(), child_id.clone()),
                    diff_added: 12,
                    diff_removed: 3,
                    summary: "ready".into(),
                },
            })
            .unwrap();

        let prompt_text =
            "check @feat/lock, inspect @wt-1, ask @poteto. Ignore @missing and dev@example.com";
        let seq = store
            .apply(CoreCommand::AppendPrompt {
                thread_id: active_bot.clone(),
                text: prompt_text.into(),
                trigger_source: TriggerSource::Operator,
            })
            .unwrap();

        let mentions = store.prompt_mentions(seq).unwrap();
        assert_eq!(mentions.len(), 3);

        assert_eq!(mentions[0].handle, "feat/lock");
        assert_eq!(mentions[0].thread_ref.thread_id, child_id);
        assert_eq!(mentions[0].diff_stats, Some((12, 3)));
        assert_eq!(mentions[0].bucket, ShelfBucket::ActiveNeedsAttention);

        assert_eq!(mentions[1].handle, "wt-1");
        assert_eq!(mentions[1].thread_ref.thread_id, child_id);

        assert_eq!(mentions[2].handle, "poteto");
        assert_eq!(mentions[2].thread_ref.thread_id, active_bot);
        assert_eq!(mentions[2].bucket, ShelfBucket::Pinned);

        let page = decode_page(&store.history_page_snapshot(&active_bot, None).unwrap());
        let event = page.events.iter().find(|e| e.seq == seq).unwrap();
        assert!(matches!(
            &event.body,
            TimelineEventBody::PromptAppended { text, .. } if text == prompt_text
        ));
    }

    #[test]
    fn sqlite_wal_store_rehydrates_full_state_and_snapshots_across_restart() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("state.db");
        let bot_id = ThreadId::from("bot-poteto");
        let child_id = ThreadId::from("wt-1");
        let snoozed_id = ThreadId::from("wt-2");

        let (successor_id, prompt_seq, pre_catalog_etag, pre_child_etag, pre_last_seq) = {
            let store = StateStore::open(&db_path, EnvironmentId::local()).unwrap();
            store
                .apply(CoreCommand::CreateThread {
                    thread_id: bot_id.clone(),
                    title: "@poteto".into(),
                    kind: bot_kind("poteto", 120_000),
                    provenance: None,
                    pinned: true,
                })
                .unwrap();
            store
                .apply(CoreCommand::CreateThread {
                    thread_id: child_id.clone(),
                    title: "feat/wal".into(),
                    kind: worktree_kind(dir.path(), "feat/wal"),
                    provenance: Some(Provenance {
                        parent_thread: GlobalThreadRef::new(EnvironmentId::local(), bot_id.clone()),
                        trigger_source: TriggerSource::EditorSessionBridge,
                        root_dispatch_id: DispatchId::from("dp-w"),
                    }),
                    pinned: false,
                })
                .unwrap();
            store
                .apply(CoreCommand::CreateThread {
                    thread_id: snoozed_id.clone(),
                    title: "feat/later".into(),
                    kind: worktree_kind(dir.path(), "feat/later"),
                    provenance: None,
                    pinned: false,
                })
                .unwrap();
            store
                .apply(CoreCommand::SnoozeThread {
                    thread_id: snoozed_id.clone(),
                    snoozed: true,
                })
                .unwrap();
            store
                .apply(CoreCommand::SetActiveRun {
                    thread_id: child_id.clone(),
                    run_id: Some(RunId::from("run-wal")),
                })
                .unwrap();
            store
                .apply(CoreCommand::RecordTokenUsage {
                    thread_id: bot_id.clone(),
                    tokens_used: 121_000,
                })
                .unwrap();
            let successor_id = store.active_pinned_bot("poteto").unwrap();

            store
                .apply(CoreCommand::DeliverWorkerMail {
                    mail: WorkerMail::WorkerDone {
                        child: GlobalThreadRef::new(EnvironmentId::local(), child_id.clone()),
                        diff_added: 7,
                        diff_removed: 1,
                        summary: "wal done".into(),
                    },
                })
                .unwrap();
            store
                .apply(CoreCommand::RequestGate {
                    thread_id: child_id.clone(),
                    gate_id: "g-1".into(),
                    question: "ship?".into(),
                })
                .unwrap();
            let prompt_seq = store
                .apply(CoreCommand::AppendPrompt {
                    thread_id: successor_id.clone(),
                    text: "review @feat/wal".into(),
                    trigger_source: TriggerSource::Operator,
                })
                .unwrap();

            let catalog_etag = store.catalog_snapshot().etag.clone();
            let child_etag = store
                .history_page_snapshot(&child_id, None)
                .unwrap()
                .etag
                .clone();
            (successor_id, prompt_seq, catalog_etag, child_etag, prompt_seq)
        };

        let raw_conn = Connection::open(&db_path).unwrap();
        let mode: String = raw_conn
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode.to_ascii_lowercase(), "wal");
        let mut opts_stmt = raw_conn.prepare("PRAGMA compile_options").unwrap();
        let has_fts5 = opts_stmt
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .filter_map(Result::ok)
            .any(|opt| opt == "ENABLE_FTS5");
        assert!(has_fts5, "bundled sqlite must include ENABLE_FTS5");
        drop(opts_stmt);
        drop(raw_conn);

        let reopened = StateStore::open(&db_path, EnvironmentId::local()).unwrap();
        assert_eq!(reopened.thread_bucket(&bot_id).unwrap(), ShelfBucket::Settled);
        assert_eq!(
            reopened.thread_bucket(&successor_id).unwrap(),
            ShelfBucket::Pinned
        );
        assert_eq!(reopened.active_pinned_bot("poteto").unwrap(), successor_id);
        assert_eq!(
            reopened.thread_bucket(&child_id).unwrap(),
            ShelfBucket::ActiveNeedsAttention
        );
        assert_eq!(
            reopened.thread_bucket(&snoozed_id).unwrap(),
            ShelfBucket::Snoozed
        );
        assert_eq!(reopened.mail_count(&successor_id).unwrap(), 1);
        assert_eq!(reopened.catalog_snapshot().etag, pre_catalog_etag);
        assert_eq!(
            reopened.history_page_snapshot(&child_id, None).unwrap().etag,
            pre_child_etag
        );

        let mentions = reopened.prompt_mentions(prompt_seq).unwrap();
        assert_eq!(mentions.len(), 1);
        assert_eq!(mentions[0].thread_ref.thread_id, child_id);
        assert_eq!(mentions[0].diff_stats, Some((7, 1)));

        let (replayed, mut rx) = reopened.subscribe_deltas(SeqCursor(0));
        assert_eq!(replayed.last().unwrap().seq, pre_last_seq);

        let next_seq = reopened
            .apply(CoreCommand::ResolveGate {
                thread_id: child_id.clone(),
                gate_id: "g-1".into(),
                approved: true,
                answer: Some("go".into()),
            })
            .unwrap();
        assert!(next_seq > pre_last_seq);
        let live = rx.try_recv().unwrap();
        assert_eq!(live.seq.0, pre_last_seq.0 + 1);
    }

    #[test]
    fn gates_failure_snooze_pin_and_settle_transitions_and_errors() {
        let dir = tempdir().unwrap();
        let store = StateStore::open(&dir.path().join("state.db"), EnvironmentId::local()).unwrap();
        let bot_id = ThreadId::from("bot-lead");
        let worker_id = ThreadId::from("wt-fail");
        let missing = ThreadId::from("no-such-thread");

        assert!(matches!(
            store.thread_bucket(&missing),
            Err(CoreError::ThreadNotFound(_))
        ));
        assert!(matches!(
            store.history_page_snapshot(&missing, None),
            Err(CoreError::ThreadNotFound(_))
        ));
        assert!(matches!(
            store.history_page_snapshot(&missing, Some(SeqCursor(10))),
            Err(CoreError::ThreadNotFound(_))
        ));

        store
            .apply(CoreCommand::CreateThread {
                thread_id: bot_id.clone(),
                title: "@lead".into(),
                kind: bot_kind("lead", 120_000),
                provenance: None,
                pinned: true,
            })
            .unwrap();
        assert!(matches!(
            store.apply(CoreCommand::CreateThread {
                thread_id: bot_id.clone(),
                title: "@lead".into(),
                kind: bot_kind("lead", 120_000),
                provenance: None,
                pinned: true,
            }),
            Err(CoreError::ThreadAlreadyExists(_))
        ));

        store
            .apply(CoreCommand::CreateThread {
                thread_id: worker_id.clone(),
                title: "feat/fail".into(),
                kind: worktree_kind(dir.path(), "feat/fail"),
                provenance: Some(Provenance {
                    parent_thread: GlobalThreadRef::new(EnvironmentId::local(), bot_id.clone()),
                    trigger_source: TriggerSource::Operator,
                    root_dispatch_id: DispatchId::from("dp-f"),
                }),
                pinned: false,
            })
            .unwrap();
        assert!(matches!(
            store.apply(CoreCommand::RecordTokenUsage {
                thread_id: worker_id.clone(),
                tokens_used: 100,
            }),
            Err(CoreError::InvalidState(_))
        ));

        store
            .apply(CoreCommand::RequestGate {
                thread_id: worker_id.clone(),
                gate_id: "g1".into(),
                question: "approve?".into(),
            })
            .unwrap();
        store
            .apply(CoreCommand::SnoozeThread {
                thread_id: worker_id.clone(),
                snoozed: true,
            })
            .unwrap();
        assert_eq!(
            store.thread_bucket(&worker_id).unwrap(),
            ShelfBucket::ActiveNeedsAttention
        );
        assert!(matches!(
            store.apply(CoreCommand::ResolveGate {
                thread_id: worker_id.clone(),
                gate_id: "missing".into(),
                approved: false,
                answer: None,
            }),
            Err(CoreError::GateNotFound { .. })
        ));
        store
            .apply(CoreCommand::ResolveGate {
                thread_id: worker_id.clone(),
                gate_id: "g1".into(),
                approved: true,
                answer: None,
            })
            .unwrap();
        assert_eq!(store.thread_bucket(&worker_id).unwrap(), ShelfBucket::Snoozed);

        store
            .apply(CoreCommand::DeliverWorkerMail {
                mail: WorkerMail::WorkerFailed {
                    child: GlobalThreadRef::new(EnvironmentId::local(), worker_id.clone()),
                    reason: "boom".into(),
                },
            })
            .unwrap();
        assert_eq!(
            store.thread_bucket(&worker_id).unwrap(),
            ShelfBucket::ActiveNeedsAttention
        );
        assert_eq!(store.mail_count(&bot_id).unwrap(), 1);

        store
            .apply(CoreCommand::SetPinned {
                thread_id: worker_id.clone(),
                pinned: true,
            })
            .unwrap();
        store
            .apply(CoreCommand::DeliverWorkerMail {
                mail: WorkerMail::DecisionGateRequested {
                    child: GlobalThreadRef::new(EnvironmentId::local(), worker_id.clone()),
                    gate_id: "g2".into(),
                    question: "retry?".into(),
                },
            })
            .unwrap();
        assert_eq!(store.mail_count(&bot_id).unwrap(), 2);
        assert_eq!(
            store.thread_bucket(&worker_id).unwrap(),
            ShelfBucket::ActiveNeedsAttention
        );

        store
            .apply(CoreCommand::SettleThread {
                thread_id: worker_id.clone(),
            })
            .unwrap();
        assert_eq!(store.thread_bucket(&worker_id).unwrap(), ShelfBucket::Settled);
    }

    #[test]
    fn subscribe_deltas_replays_after_cursor_and_streams_live_events_without_gaps() {
        let dir = tempdir().unwrap();
        let store = StateStore::open(&dir.path().join("state.db"), EnvironmentId::local()).unwrap();
        let thread_id = ThreadId::from("wt-stream");

        let seq1 = store
            .apply(CoreCommand::CreateThread {
                thread_id: thread_id.clone(),
                title: "feat/stream".into(),
                kind: worktree_kind(dir.path(), "feat/stream"),
                provenance: None,
                pinned: false,
            })
            .unwrap();
        let seq2 = store
            .apply(CoreCommand::AppendPrompt {
                thread_id: thread_id.clone(),
                text: "one".into(),
                trigger_source: TriggerSource::Operator,
            })
            .unwrap();
        let seq3 = store
            .apply(CoreCommand::AppendPrompt {
                thread_id: thread_id.clone(),
                text: "two".into(),
                trigger_source: TriggerSource::Operator,
            })
            .unwrap();
        assert_eq!((seq1, seq2, seq3), (SeqCursor(1), SeqCursor(2), SeqCursor(3)));

        let (replayed, mut rx) = store.subscribe_deltas(SeqCursor(1));
        let replayed_seqs: Vec<u64> = replayed.iter().map(|e| e.seq.0).collect();
        assert_eq!(replayed_seqs, vec![2, 3]);

        let seq4 = store
            .apply(CoreCommand::AppendPrompt {
                thread_id: thread_id.clone(),
                text: "three".into(),
                trigger_source: TriggerSource::Operator,
            })
            .unwrap();
        let seq5 = store
            .apply(CoreCommand::AppendPrompt {
                thread_id,
                text: "four".into(),
                trigger_source: TriggerSource::Operator,
            })
            .unwrap();
        assert_eq!((seq4, seq5), (SeqCursor(4), SeqCursor(5)));
        assert_eq!(rx.try_recv().unwrap().seq, SeqCursor(4));
        assert_eq!(rx.try_recv().unwrap().seq, SeqCursor(5));
        assert!(rx.try_recv().is_err());
    }
}
