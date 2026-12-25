use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::ids::{EnvironmentId, Etag, GlobalThreadRef, RunId, SeqCursor, ThreadId};
use crate::thread::{
    DriverKind, Provenance, ShelfBucket, ThreadKind, ThreadSummary, TriggerSource, WorkerMail,
};

pub const MAX_EVENTS_PER_PAGE: usize = 100;
pub const MAX_INLINE_PATCH_BYTES: usize = 256 * 1024;
pub const PTY_RING_BUFFER_BYTES: usize = 1024 * 1024;
pub const DEFAULT_HANDOFF_AT_TOKENS: u64 = 120_000;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ProtoError {
    #[error("thread summary wire size {actual} exceeds limit {max}")]
    SummaryExceedsWireLimit { actual: usize, max: usize },
    #[error("postcard serialization failed: {0}")]
    Postcard(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TimelineEventBody {
    ThreadCreated {
        title: String,
        kind: ThreadKind,
        provenance: Option<Provenance>,
    },
    PromptAppended {
        text: String,
        trigger_source: TriggerSource,
    },
    AssistantDelta {
        text: String,
    },
    ActiveRunChanged {
        run_id: Option<RunId>,
    },
    GateRequested {
        gate_id: String,
        question: String,
    },
    GateResolved {
        gate_id: String,
        approved: bool,
        answer: Option<String>,
    },
    WorkerMailReceived {
        mail: WorkerMail,
    },
    TokenUsageRecorded {
        tokens_used: u64,
    },
    ThreadRotated {
        successor: GlobalThreadRef,
    },
    BucketChanged {
        bucket: ShelfBucket,
    },
    PinnedChanged {
        pinned: bool,
    },
    SnoozedChanged {
        snoozed: bool,
    },
    Settled,
    DriverSwitched {
        driver: DriverKind,
    },
    PullRequestLinked {
        pr_url: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimelineEvent {
    pub seq: SeqCursor,
    pub thread_ref: GlobalThreadRef,
    pub timestamp_ms: i64,
    pub body: TimelineEventBody,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimelinePage {
    pub thread_ref: GlobalThreadRef,
    pub events: Vec<TimelineEvent>,
    pub next_before_seq: Option<SeqCursor>,
    pub history_etag: Etag,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffFileEntry {
    pub path: String,
    pub added: u32,
    pub removed: u32,
    pub capped: bool,
    pub binary: bool,
    pub byte_len: u64,
    pub patch: Option<String>,
}

#[derive(Debug, Error, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RpcError {
    #[error("environment offline: {environment_id}")]
    EnvironmentOffline { environment_id: EnvironmentId },
    #[error("not found: {0}")]
    NotFound(String),
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    #[error("transport error: {0}")]
    Transport(String),
    #[error("internal error: {0}")]
    Internal(String),
    #[error("delta replay truncated; latest local seq is {latest_seq}")]
    DeltaReplayTruncated { latest_seq: SeqCursor },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RpcCommand {
    GetCatalog,
    GetHistoryPage {
        thread_ref: GlobalThreadRef,
        before_seq: Option<SeqCursor>,
    },
    SubscribeDeltas {
        since: SeqCursor,
    },
    CreateThread {
        thread_id: ThreadId,
        title: String,
        kind: ThreadKind,
        provenance: Option<Provenance>,
        pinned: bool,
    },
    AppendPrompt {
        thread_ref: GlobalThreadRef,
        text: String,
        trigger_source: TriggerSource,
    },
    ResolveGate {
        thread_ref: GlobalThreadRef,
        gate_id: String,
        approved: bool,
        answer: Option<String>,
    },
    DeliverWorkerMail {
        mail: WorkerMail,
    },
    SetPinned {
        thread_ref: GlobalThreadRef,
        pinned: bool,
    },
    SnoozeThread {
        thread_ref: GlobalThreadRef,
        snoozed: bool,
    },
    SettleThread {
        thread_ref: GlobalThreadRef,
    },
    GetDiffSnapshot {
        thread_ref: GlobalThreadRef,
    },
    ExpandFilePatch {
        thread_ref: GlobalThreadRef,
        rel_path: String,
    },
    StageDiffHunk {
        thread_ref: GlobalThreadRef,
        rel_path: String,
        hunk_patch: String,
        staged: bool,
    },
    GetCatalogConditional {
        if_none_match: Option<Etag>,
    },
    GetHistoryPageConditional {
        thread_ref: GlobalThreadRef,
        before_seq: Option<SeqCursor>,
        if_none_match: Option<Etag>,
    },
    SwitchThreadDriver {
        thread_ref: GlobalThreadRef,
        driver: DriverKind,
    },
    StopThreadRun {
        thread_ref: GlobalThreadRef,
    },
    CommitWorktree {
        thread_ref: GlobalThreadRef,
        message: String,
    },
    PushWorktree {
        thread_ref: GlobalThreadRef,
        remote: String,
    },
    OpenWorktreePr {
        thread_ref: GlobalThreadRef,
        title: String,
        body: String,
        base: Option<String>,
    },
}

impl RpcCommand {
    pub fn is_mutating(&self) -> bool {
        !matches!(
            self,
            Self::GetCatalog
                | Self::GetCatalogConditional { .. }
                | Self::GetHistoryPage { .. }
                | Self::GetHistoryPageConditional { .. }
                | Self::SubscribeDeltas { .. }
                | Self::GetDiffSnapshot { .. }
                | Self::ExpandFilePatch { .. }
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RpcResponse {
    Ack {
        seq: SeqCursor,
    },
    Catalog {
        summaries: Vec<ThreadSummary>,
        etag: Etag,
    },
    HistoryPage(TimelinePage),
    Deltas {
        events: Vec<TimelineEvent>,
    },
    DiffSnapshot {
        files: Vec<DiffFileEntry>,
    },
    FilePatch {
        rel_path: String,
        patch: String,
    },
    Error(RpcError),
    NotModified {
        etag: Etag,
    },
    CommitCreated {
        commit_oid: String,
    },
    BranchPushed {
        remote: String,
        branch: String,
    },
    PullRequestOpened {
        pr_url: String,
    },
}
